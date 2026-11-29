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
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"maps"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"

	"github.com/pantacor/pantahub-devmode-mqtt-agent/internal/vibeops"
)

const (
	maxOps     = 500
	maxInline  = 512 << 10
	maxSources = 64
	maxStrip   = 8
	// maxOwnerID is the largest uid or gid, as an int64 so the check also
	// builds where int is 32 bits.
	maxOwnerID int64 = 1<<32 - 2
)

var applyIDRe = regexp.MustCompile(`^[A-Za-z0-9_.-]{1,64}$`)

var errTooBig = errors.New("source is larger than declared")

// source is a Hub object: its sha256, size and signed link.
type source struct {
	SHA256 string `json:"sha256"`
	Size   int64  `json:"size"`
	URL    string `json:"url,omitempty"`
}

// hubOp is one op of APPLY_CHANGES as the Hub sends it.
type hubOp struct {
	Op        string  `json:"op"`
	Path      string  `json:"path"`
	Mode      string  `json:"mode"`
	UID       *int    `json:"uid,omitempty"`
	GID       *int    `json:"gid,omitempty"`
	Text      *string `json:"text"`
	Base64    *string `json:"base64"`
	Source    *source `json:"source"`
	Dest      string  `json:"dest"`
	Strip     int     `json:"strip"`
	From      string  `json:"from"`
	To        string  `json:"to"`
	Target    string  `json:"target"`
	Parents   bool    `json:"parents"`
	Recursive bool    `json:"recursive"`
}

type applyArgs struct {
	ApplyID string            `json:"apply_id"`
	Ops     []hubOp           `json:"ops"`
	Sources map[string]source `json:"sources"`
	// Reset drops all the devmode changes first, so the ops build on the image.
	Reset bool `json:"reset"`
	// Bundle is a tar or tar.gz laid out like the root, applied after the ops.
	Bundle *source `json:"bundle"`
}

func newApplyID() string {
	b := make([]byte, 8)
	_, _ = rand.Read(b)
	return "a" + hex.EncodeToString(b)
}

// opsOf turns the Hub's ops into vibe-ops' apply ops. A source is
// filled in with the local file once it is downloaded. warn notes what
// vibe-ops cannot do exactly as asked.
func opsOf(list []hubOp) ([]map[string]any, *Error) {
	if len(list) > maxOps {
		return nil, errf(CodeTooLarge, "more than %d ops", maxOps)
	}
	out := make([]map[string]any, 0, len(list))
	inline := 0
	for i, o := range list {
		bad := func(format string, args ...any) *Error {
			return errf(CodeInvalidArgument, "op %d (%s): %s", i, o.Op, fmt.Sprintf(format, args...)).with("op_index", i).with("op", o.Op)
		}
		if o.Mode != "" {
			if _, err := strconv.ParseUint(o.Mode, 8, 12); err != nil {
				return nil, bad("mode must be octal")
			}
		}
		if o.UID != nil || o.GID != nil {
			if o.Op != "put" && o.Op != "mkdir" && o.Op != "symlink" {
				return nil, bad("uid and gid go with put, mkdir and symlink")
			}
			for _, id := range []*int{o.UID, o.GID} {
				if id != nil && (*id < 0 || int64(*id) > maxOwnerID) {
					return nil, bad("uid and gid are 0 to %d", maxOwnerID)
				}
			}
		}
		m := map[string]any{"op": o.Op, "path": o.Path}
		owner := func() {
			if o.UID != nil {
				m["uid"] = *o.UID
			}
			if o.GID != nil {
				m["gid"] = *o.GID
			}
		}
		switch o.Op {
		case "put":
			n := 0
			for _, set := range []bool{o.Text != nil, o.Base64 != nil, o.Source != nil} {
				if set {
					n++
				}
			}
			if o.Path == "" || n != 1 {
				return nil, bad("needs a path and exactly one of text, base64, source")
			}
			switch {
			case o.Text != nil:
				m["text"] = *o.Text
				inline += len(*o.Text)
			case o.Base64 != nil:
				if _, err := base64.StdEncoding.DecodeString(*o.Base64); err != nil {
					return nil, bad("bad base64")
				}
				m["base64"] = *o.Base64
				inline += len(*o.Base64)
			}
			if o.Mode != "" {
				m["mode"] = o.Mode
			}
			owner()
		case "untar":
			if o.Source == nil || o.Strip < 0 || o.Strip > maxStrip {
				return nil, bad("needs a source and strip 0..%d", maxStrip)
			}
			delete(m, "path")
			if o.Dest != "" {
				m["dest"] = o.Dest
			}
			if o.Strip > 0 {
				m["strip"] = o.Strip
			}
		case "mkdir":
			if o.Path == "" {
				return nil, bad("needs a path")
			}
			// an existing folder is fine, as before
			m["parents"] = true
			if o.Mode != "" {
				m["mode"] = o.Mode
			}
			owner()
		case "rm", "rmdir":
			if o.Path == "" {
				return nil, bad("needs a path")
			}
			m["op"] = "rm"
			if o.Op == "rm" && o.Recursive {
				m["recursive"] = true
			}
		case "mv":
			if o.From == "" || o.To == "" {
				return nil, bad("needs from and to")
			}
			delete(m, "path")
			m["from"], m["to"] = o.From, o.To
		case "chmod":
			if o.Path == "" || o.Mode == "" {
				return nil, bad("needs a path and a mode")
			}
			m["mode"] = o.Mode
		case "symlink":
			if o.Path == "" || o.Target == "" {
				return nil, bad("needs a path and a target")
			}
			m["target"] = o.Target
			owner()
		default:
			return nil, bad("unknown op")
		}
		out = append(out, m)
	}
	if inline > maxInline {
		return nil, errf(CodeTooLarge, "inline content is %d bytes, the limit is %d", inline, maxInline)
	}
	return out, nil
}

// staged is the downloaded sources, by sha256.
type staged struct {
	dir   string
	files map[string]string
}

func (s *staged) remove() {
	if s.dir != "" {
		_ = os.RemoveAll(s.dir)
	}
}

// stage downloads every source of the ops and the bundle and checks them
// before anything on the device is changed.
func (c *Connector) stage(ctx context.Context, a applyArgs) (*staged, *Error) {
	st := &staged{files: map[string]string{}}
	var list []source
	wanted := []*source{}
	for _, o := range a.Ops {
		if o.Source != nil {
			wanted = append(wanted, o.Source)
		}
	}
	if a.Bundle != nil {
		wanted = append(wanted, a.Bundle)
	}
	for _, w := range wanted {
		src := *w
		if known, ok := a.Sources[src.SHA256]; ok {
			if src.URL == "" {
				src.URL = known.URL
			}
			if src.Size == 0 {
				src.Size = known.Size
			}
		}
		if _, dup := st.files[src.SHA256]; !dup {
			st.files[src.SHA256] = ""
			list = append(list, src)
		}
	}
	if len(list) > maxSources {
		return st, errf(CodeTooLarge, "more than %d sources", maxSources)
	}
	if len(list) == 0 {
		return st, nil
	}
	if err := os.MkdirAll(c.tempDir, 0o700); err != nil {
		return st, errf(CodeInternal, "%v", err)
	}
	var err error
	if st.dir, err = os.MkdirTemp(c.tempDir, "staging-"); err != nil {
		return st, errf(CodeInternal, "%v", err)
	}
	for _, src := range list {
		file, e := c.fetch(ctx, st.dir, src)
		if e != nil {
			return st, e
		}
		st.files[src.SHA256] = file
	}
	return st, nil
}

type limitWriter struct {
	w   io.Writer
	n   int64
	err error
}

func (l *limitWriter) Write(p []byte) (int, error) {
	if int64(len(p)) > l.n {
		return 0, l.err
	}
	l.n -= int64(len(p))
	return l.w.Write(p)
}

// fetch downloads one source from the Hub into dir and checks its size and
// sha256.
func (c *Connector) fetch(ctx context.Context, dir string, src source) (string, *Error) {
	if !isSHA(src.SHA256) || src.Size < 0 {
		return "", errf(CodeInvalidArgument, "bad source %q", src.SHA256)
	}
	if src.URL == "" {
		return "", errf(CodeObjectMissing, "source %s has no url", src.SHA256)
	}
	u, err := url.Parse(src.URL)
	if err != nil || u.Host == "" {
		return "", errf(CodeInvalidArgument, "bad source url")
	}
	if !strings.EqualFold(u.Hostname(), c.hubHost) {
		return "", errf(CodeHostNotAllowed, "host %q is not the Hub", u.Hostname())
	}
	file := filepath.Join(dir, src.SHA256)
	f, err := os.OpenFile(file, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0o600) //nolint:gosec // G304: the name is a checked sha256
	if err != nil {
		return "", errf(CodeInternal, "%v", err)
	}
	h := sha256.New()
	lw := &limitWriter{w: io.MultiWriter(f, h), n: src.Size, err: errTooBig}
	_, derr := c.objects.DownloadObject(ctx, src.URL, lw)
	cerr := f.Close()
	switch {
	case errors.Is(derr, errTooBig):
		return "", errf(CodeObjectMissing, "source %s is larger than the declared %d bytes", src.SHA256, src.Size)
	case derr != nil && strings.Contains(derr.Error(), "HTTP 404"):
		return "", errf(CodeObjectMissing, "source not found: %v", derr)
	case derr != nil:
		return "", retryable(errf(CodeInternal, "download failed: %v", derr))
	case cerr != nil:
		return "", errf(CodeInternal, "%v", cerr)
	case lw.n != 0:
		return "", errf(CodeObjectMissing, "source %s has %d bytes, declared %d", src.SHA256, src.Size-lw.n, src.Size)
	case hex.EncodeToString(h.Sum(nil)) != src.SHA256:
		return "", errf(CodeObjectMissing, "source %s does not match its sha256", src.SHA256)
	}
	return file, nil
}

// applied is vibe-ops' apply answer.
type applied struct {
	Restarted []serviceState `json:"restarted"`
}

// keepCode are the codes an op's failure keeps; the others are APPLY_FAILED.
var keepCode = map[string]bool{CodeInvalidPath: true, CodeInvalidArgument: true, CodePermissionDenied: true, CodeNotInDevMode: true, CodeNoSpace: true, CodeNotAllowed: true}

// runApply runs the ops through apply and restarts the services after the
// last. A rm of a path that is not there is not an error but a warning, so
// each rm waits for the ops before it, looks at the path with stat, and goes
// out with missing_ok for a path that may vanish in between.
func (c *Connector) runApply(ctx context.Context, list []map[string]any, names []string, restart []string, warn func(string)) ([]serviceState, *Error) {
	seg := []map[string]any{}
	idx := []int{} // the place in list of each op of seg
	flush := func(restart []string) ([]serviceState, *Error) {
		var out applied
		err := c.ops.Call(ctx, "apply", map[string]any{"ops": seg, "restart": restart}, &out)
		var de *vibeops.Error
		if err == nil {
			seg, idx = seg[:0:0], idx[:0:0]
			return out.Restarted, nil
		}
		if !errors.As(err, &de) || de.Index == nil || *de.Index >= len(idx) {
			return nil, fromOps(err)
		}
		i := idx[*de.Index]
		e := fromOps(err)
		cause := e.Code
		if !keepCode[e.Code] {
			e = errf(CodeApplyFailed, "op %d (%s) failed: %s", i, names[i], de.Message)
		}
		return nil, e.with("op_index", i).with("op", names[i]).with("reason", de.Message).with("cause", cause).with("undone", false)
	}
	for i, o := range list {
		if o["op"] == "rm" {
			if len(seg) > 0 {
				if _, e := flush(nil); e != nil {
					return nil, e
				}
			}
			var st entry
			if e := c.do(ctx, "stat", map[string]any{"path": o["path"]}, &st); e != nil && e.Code == CodeNotFound {
				warn(fmt.Sprintf("%v was not there; nothing to remove", o["path"]))
				continue
			}
			o = maps.Clone(o)
			o["missing_ok"] = true
		}
		seg, idx = append(seg, o), append(idx, i)
	}
	if len(seg) == 0 && len(restart) == 0 {
		return nil, nil
	}
	return flush(restart)
}

func startedAll(list []serviceState) bool {
	for _, s := range list {
		if s.State != "started" && s.State != "unknown" {
			return false
		}
	}
	return true
}

// changeResult gives an apply or a reset the Hub's shape: restarted is a
// bool, and started a bool that is only there after a restart.
func changeResult(out map[string]any, restart []string, restarted []serviceState, warnings []string) map[string]any {
	out["restarted"] = len(restart) > 0
	out["rebooting"] = false
	if len(restart) > 0 {
		out["started"] = len(restarted) == len(restart) && startedAll(restarted)
	}
	if len(warnings) > 0 {
		out["warnings"] = warnings
	}
	return out
}

func (c *Connector) applyChanges(cl *call) (reply, *Error) {
	var a applyArgs
	if e := cl.decode(&a); e != nil {
		return reply{}, e
	}
	if a.ApplyID == "" {
		a.ApplyID = newApplyID()
	}
	switch {
	case !applyIDRe.MatchString(a.ApplyID):
		return reply{}, errf(CodeInvalidArgument, "bad apply_id")
	case len(a.Ops) == 0 && !a.Reset && a.Bundle == nil:
		return reply{}, errf(CodeApplyNotFound, "no apply with id %q: this agent runs a batch to its end within the call, it cannot be waited for later", a.ApplyID)
	}
	restart, e := cl.restartList()
	if e != nil {
		return reply{}, e
	}
	var warnings []string
	warn := func(w string) { warnings = append(warnings, w) }
	list, e := opsOf(a.Ops)
	if e != nil {
		return reply{}, e
	}
	st, e := c.stage(cl.ctx, a)
	defer st.remove()
	if e != nil {
		return reply{}, e
	}
	names := make([]string, 0, len(list)+1)
	for i, o := range a.Ops {
		names = append(names, o.Op)
		if o.Source != nil {
			list[i]["file"] = st.files[o.Source.SHA256]
		}
	}
	if a.Bundle != nil {
		list = append(list, map[string]any{"op": "untar", "file": st.files[a.Bundle.SHA256]})
		names = append(names, "bundle")
	}
	if a.Reset {
		if e := c.do(cl.ctx, "reset", nil, nil); e != nil {
			return reply{}, e
		}
	}
	var restarted []serviceState
	if len(list) > 0 || len(restart) > 0 {
		if restarted, e = c.runApply(cl.ctx, list, names, restart, warn); e != nil {
			if a.Reset {
				e.with("reset_done", true)
			}
			return reply{}, e
		}
	}
	out := map[string]any{"apply_id": a.ApplyID, "applied": len(list)}
	if a.Reset {
		out["reset"] = true
	}
	return reply{result: changeResult(out, restart, restarted, warnings), cursor: c.mark(cl.ctx, restart)}, nil
}

func (c *Connector) reset(cl *call) (reply, *Error) {
	restart, e := cl.restartList()
	if e != nil {
		return reply{}, e
	}
	if e := c.do(cl.ctx, "reset", nil, nil); e != nil {
		return reply{}, e
	}
	var restarted []serviceState
	if len(restart) > 0 {
		var out applied
		if e := c.do(cl.ctx, "apply", map[string]any{"ops": []any{}, "restart": restart}, &out); e != nil {
			return reply{}, e.with("reset_done", true)
		}
		restarted = out.Restarted
	}
	out := map[string]any{"reset": true, "applied": 0}
	return reply{result: changeResult(out, restart, restarted, nil), cursor: c.mark(cl.ctx, restart)}, nil
}
