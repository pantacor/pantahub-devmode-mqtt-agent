// Copyright (c) 2026 Pantacor Ltd.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
//   Unless required by applicable law or agreed to in writing, software
//   distributed under the License is distributed on an "AS IS" BASIS,
//   WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
//   See the License for the specific language governing permissions and
//   limitations under the License.
//

package wire

import (
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"path"
	"sort"
	"strconv"
	"strings"
	"time"
)

const (
	defaultEntries   = 500
	maxEntries       = 2000
	maxStatPaths     = 100
	maxHashPaths     = 2000
	defaultHashBytes = 256 << 20
	maxHashBytes     = 512 << 20
	hashBudget       = 150 * time.Second
	defaultReadBytes = 32768
	maxReadBytes     = 65536
	// maxInlineSHA is the largest file GET_FILE also hashes.
	maxInlineSHA = 16 << 20
	// chunk is what one vibe-ops get reads, its limit.
	chunk = 1 << 20
	// uploadBase and uploadMinRate set how long an upload may take.
	uploadBase    = 5 * time.Minute
	uploadMinRate = 32 << 10
)

// entry is a file as vibe-ops describes it.
type entry struct {
	Name   string `json:"name"`
	Type   string `json:"type"`
	Size   int64  `json:"size"`
	Mode   string `json:"mode"`
	MTime  int64  `json:"mtime"`
	Target string `json:"target,omitempty"`
	UID    *int   `json:"uid"`
	GID    *int   `json:"gid"`
	Origin string `json:"origin"`
}

// fileEntry is a file as the Hub reads it.
type fileEntry struct {
	Path   string `json:"path"`
	Exists *bool  `json:"exists,omitempty"`
	Type   string `json:"type,omitempty"`
	Size   int64  `json:"size"`
	Mode   string `json:"mode,omitempty"`
	UID    *int   `json:"uid,omitempty"`
	GID    *int   `json:"gid,omitempty"`
	MTime  string `json:"mtime,omitempty"`
	Target string `json:"target,omitempty"`
	Origin string `json:"origin,omitempty"`
	SHA256 string `json:"sha256,omitempty"`
}

// hubOrigin is the Hub's word for vibe-ops' origin: a path changed in the
// session is "inlay".
func hubOrigin(origin string) string {
	if origin == "changed" {
		return "inlay"
	}
	return origin
}

func hubEntry(p string, e entry) fileEntry {
	return fileEntry{Path: p, Type: e.Type, Size: e.Size, Mode: e.Mode, Target: e.Target, UID: e.UID, GID: e.GID, Origin: hubOrigin(e.Origin),
		MTime: time.Unix(e.MTime, 0).UTC().Format(time.RFC3339)}
}

// cleanPath is a Hub path as vibe-ops takes it: "." for the root.
func cleanPath(p string) string {
	if p = strings.Trim(p, "/"); p == "" {
		return "."
	}
	return p
}

func join(dir, name string) string {
	if dir == "." {
		return name
	}
	return path.Join(dir, name)
}

func (c *Connector) list(ctx context.Context, dir string) ([]entry, *Error) {
	var out struct {
		Entries []entry `json:"entries"`
	}
	if e := c.do(ctx, "ls", map[string]any{"path": dir}, &out); e != nil {
		return nil, e
	}
	sort.Slice(out.Entries, func(i, j int) bool { return out.Entries[i].Name < out.Entries[j].Name })
	return out.Entries, nil
}

// lister walks folders with ls, in name order, from after a page mark.
type lister struct {
	c         *Connector
	ctx       context.Context
	max       int
	bytes     int // room for the entries, 0 for no limit
	used      int
	recursive bool
	after     string
	skipping  bool
	out       []fileEntry
	next      string
	full      bool
}

func (l *lister) dir(dir string) *Error {
	entries, e := l.c.list(l.ctx, dir)
	if e != nil {
		return e
	}
	for _, en := range entries {
		if l.full {
			return nil
		}
		child := join(dir, en.Name)
		l.add(hubEntry(child, en))
		if l.recursive && en.Type == "dir" && !l.full {
			if e := l.dir(child); e != nil {
				return e
			}
		}
	}
	return nil
}

func (l *lister) add(e fileEntry) {
	if l.skipping {
		if e.Path == l.after {
			l.skipping = false
		}
		return
	}
	b, _ := json.Marshal(e)
	if len(l.out) >= l.max || (l.bytes > 0 && len(l.out) > 0 && l.used+len(b)+1 > l.bytes) {
		l.full, l.next = true, l.out[len(l.out)-1].Path
		return
	}
	l.used += len(b) + 1
	l.out = append(l.out, e)
}

func (c *Connector) ls(cl *call) (reply, *Error) {
	var a struct {
		Path       string `json:"path"`
		Recursive  bool   `json:"recursive"`
		MaxEntries int    `json:"max_entries"`
		Page       string `json:"page"`
	}
	if e := cl.decode(&a); e != nil {
		return reply{}, e
	}
	if a.MaxEntries <= 0 {
		a.MaxEntries = defaultEntries
	}
	if a.MaxEntries > maxEntries {
		return reply{}, errf(CodeTooLarge, "max_entries is at most %d", maxEntries)
	}
	l := &lister{c: c, ctx: cl.ctx, max: a.MaxEntries, bytes: cl.budget(), recursive: a.Recursive, after: a.Page, skipping: a.Page != ""}
	if e := l.dir(cleanPath(a.Path)); e != nil {
		return reply{}, e
	}
	out := map[string]any{"entries": append([]fileEntry{}, l.out...)}
	if l.next != "" {
		out["next_page"] = l.next
	}
	return reply{result: out}, nil
}

func (c *Connector) statOne(ctx context.Context, p string) (entry, *Error) {
	var en entry
	e := c.do(ctx, "stat", map[string]any{"path": cleanPath(p)}, &en)
	return en, e
}

func (c *Connector) stat(cl *call) (reply, *Error) {
	var a struct {
		Paths []string `json:"paths"`
	}
	if e := cl.decode(&a); e != nil {
		return reply{}, e
	}
	if len(a.Paths) == 0 || len(a.Paths) > maxStatPaths {
		return reply{}, errf(CodeInvalidArgument, "paths needs 1..%d entries", maxStatPaths)
	}
	out := make([]fileEntry, 0, len(a.Paths))
	for _, p := range a.Paths {
		yes, no := true, false
		en, e := c.statOne(cl.ctx, p)
		switch {
		case e != nil && e.Code == CodeNotFound:
			out = append(out, fileEntry{Path: p, Exists: &no})
			continue
		case e != nil:
			return reply{}, e
		}
		fe := hubEntry(p, en)
		fe.Exists = &yes
		out = append(out, fe)
	}
	return reply{result: out}, nil
}

// chunkOut is one answer of vibe-ops' get.
type chunkOut struct {
	Size   int64   `json:"size"`
	Offset int64   `json:"offset"`
	Length int     `json:"length"`
	EOF    bool    `json:"eof"`
	Text   *string `json:"text"`
	Base64 *string `json:"base64"`
}

func (ch *chunkOut) bytes() []byte {
	if ch.Text != nil {
		return []byte(*ch.Text)
	}
	if ch.Base64 != nil {
		b, _ := base64.StdEncoding.DecodeString(*ch.Base64)
		return b
	}
	return nil
}

func (c *Connector) getChunk(ctx context.Context, p string, off int64, max int) (*chunkOut, *Error) {
	var ch chunkOut
	if e := c.do(ctx, "get", map[string]any{"path": cleanPath(p), "offset": off, "max": max}, &ch); e != nil {
		return nil, e
	}
	return &ch, nil
}

// read copies the file at p to w, chunk by chunk, and returns its size as
// vibe-ops reported it first.
func (c *Connector) read(ctx context.Context, p string, w io.Writer) (int64, *Error) {
	var off, size int64 = 0, -1
	for {
		ch, e := c.getChunk(ctx, p, off, chunk)
		if e != nil {
			return 0, e
		}
		if size < 0 {
			size = ch.Size
		}
		b := ch.bytes()
		if _, err := w.Write(b); err != nil {
			return 0, errf(CodeInternal, "%v", err)
		}
		off += int64(len(b))
		if ch.EOF || len(b) == 0 {
			return size, nil
		}
	}
}

// sum is the sha256 and the size of the file at p, from vibe-ops' hash.
func (c *Connector) sum(ctx context.Context, p string) (string, int64, *Error) {
	var out struct {
		SHA256 string `json:"sha256"`
		Size   int64  `json:"size"`
	}
	if e := c.do(ctx, "hash", map[string]any{"path": cleanPath(p)}, &out); e != nil {
		return "", 0, e
	}
	return out.SHA256, out.Size, nil
}

func (c *Connector) hash(cl *call) (reply, *Error) {
	var a struct {
		Paths    []string `json:"paths"`
		Dir      string   `json:"dir"`
		MaxBytes int64    `json:"max_bytes"`
		Page     string   `json:"page"`
	}
	if e := cl.decode(&a); e != nil {
		return reply{}, e
	}
	if a.MaxBytes <= 0 {
		a.MaxBytes = defaultHashBytes
	}
	if a.MaxBytes > maxHashBytes || len(a.Paths) > maxHashPaths || (len(a.Paths) == 0) == (a.Dir == "") {
		return reply{}, errf(CodeInvalidArgument, "give paths (at most %d) or dir, and max_bytes at most %d", maxHashPaths, int64(maxHashBytes))
	}
	start := 0
	if a.Page != "" {
		n, err := strconv.Atoi(a.Page)
		if err != nil || n < 0 {
			return reply{}, errf(CodeInvalidArgument, "bad page")
		}
		start = n
	}
	list := a.Paths
	if a.Dir != "" {
		l := &lister{c: c, ctx: cl.ctx, max: 1 << 30, recursive: true}
		if e := l.dir(cleanPath(a.Dir)); e != nil {
			return reply{}, e
		}
		for _, e := range l.out {
			list = append(list, e.Path)
		}
		sort.Strings(list)
	}
	ctx, cancel := context.WithTimeout(cl.ctx, hashBudget)
	defer cancel()
	out := []fileEntry{}
	var hashed int64
	for i := start; i < len(list); i++ {
		if hashed >= a.MaxBytes || ctx.Err() != nil {
			return reply{result: map[string]any{"entries": out, "truncated": true, "next_page": strconv.Itoa(i)}}, nil
		}
		en, e := c.statOne(ctx, list[i])
		if e != nil {
			return reply{}, e
		}
		fe := fileEntry{Path: list[i], Type: en.Type, Size: en.Size, Mode: en.Mode, Target: en.Target}
		if en.Type == "file" {
			if fe.SHA256, _, e = c.sum(ctx, list[i]); e != nil {
				return reply{}, e
			}
			hashed += en.Size
		}
		out = append(out, fe)
	}
	return reply{result: map[string]any{"entries": out, "truncated": false}}, nil
}

func isSHA(v string) bool {
	if len(v) != 64 {
		return false
	}
	_, err := hex.DecodeString(v)
	return err == nil && v == strings.ToLower(v)
}

func (c *Connector) getFile(cl *call) (reply, *Error) {
	var a struct {
		Path     string `json:"path"`
		Offset   int64  `json:"offset"`
		MaxBytes int    `json:"max_bytes"`
		HashOnly bool   `json:"hash_only"`
		SHA256   string `json:"sha256"`
		ToURL    string `json:"to_url"`
		PutURL   string `json:"put_url"`
	}
	if e := cl.decode(&a); e != nil {
		return reply{}, e
	}
	if a.ToURL == "" {
		a.ToURL = a.PutURL
	}
	if a.MaxBytes <= 0 {
		a.MaxBytes = defaultReadBytes
	}
	if a.MaxBytes > maxReadBytes || a.Offset < 0 {
		return reply{}, errf(CodeInvalidArgument, "max_bytes is at most %d and offset not negative", maxReadBytes)
	}
	if a.ToURL != "" {
		if !isSHA(a.SHA256) {
			return reply{}, errf(CodeInvalidArgument, "to_url needs the sha256 the caller expects")
		}
		return c.upload(cl.ctx, a.Path, a.SHA256, a.ToURL)
	}
	if a.HashOnly {
		sum, size, e := c.sum(cl.ctx, a.Path)
		if e != nil {
			return reply{}, e
		}
		return reply{result: map[string]any{"size": size, "sha256": sum}}, nil
	}
	ch, e := c.getChunk(cl.ctx, a.Path, a.Offset, a.MaxBytes)
	if e != nil {
		return reply{}, e
	}
	b := ch.bytes()
	out := map[string]any{"size": ch.Size, "offset": a.Offset, "bytes": len(b), "eof": ch.EOF}
	if ch.Text != nil {
		out["text"] = *ch.Text
	} else {
		out["base64"] = base64.StdEncoding.EncodeToString(b)
	}
	switch {
	case a.Offset == 0 && ch.EOF:
		h := sha256.Sum256(b)
		out["sha256"] = hex.EncodeToString(h[:])
	case ch.Size <= maxInlineSHA:
		if sum, _, e := c.sum(cl.ctx, a.Path); e == nil {
			out["sha256"] = sum
		}
	}
	return reply{result: out}, nil
}

// putFile keeps PUT_FILE an upload: without a target GET_FILE would answer
// with the file's content instead.
func (c *Connector) putFile(cl *call) (reply, *Error) {
	if cl.a.str("put_url") == "" || cl.a.str("sha256") == "" {
		return reply{}, errf(CodeInvalidArgument, "needs sha256 and put_url")
	}
	return c.getFile(cl)
}

func uploadTimeout(size int64) time.Duration {
	return uploadBase + time.Duration(size/uploadMinRate)*time.Second
}

// upload reads the file through vibe-ops and PUTs it to the Hub's link; the
// bytes must have the sha256 the Hub expects.
func (c *Connector) upload(ctx context.Context, p, sha, toURL string) (reply, *Error) {
	first, e := c.getChunk(ctx, p, 0, 0)
	if e != nil {
		return reply{}, e
	}
	size := first.Size
	pr, pw := io.Pipe()
	h := sha256.New()
	go func() {
		n, e := c.read(c.bg, p, io.MultiWriter(pw, h))
		if e == nil && n != size {
			e = retryable(errf(CodeChangedDuringRead, "%s changed while it was uploaded", p))
		}
		if e != nil {
			pw.CloseWithError(e)
			return
		}
		pw.Close()
	}()
	uctx, cancel := context.WithTimeout(c.bg, uploadTimeout(size))
	defer cancel()
	err := c.objects.UploadObject(uctx, toURL, pr, size)
	_ = pr.Close()
	if err != nil {
		var we *Error
		if errors.As(err, &we) {
			return reply{}, we
		}
		return reply{}, retryable(errf(CodeInternal, "upload failed: %v", err))
	}
	if hex.EncodeToString(h.Sum(nil)) != sha {
		return reply{}, retryable(errf(CodeChangedDuringRead, "%s changed while it was uploaded", p))
	}
	return reply{result: map[string]any{"size": size, "sha256": sha}}, nil
}
