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

package vibeopstest

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"path"
	"sort"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	"github.com/pantacor/pantahub-devmode-mqtt-agent/internal/vibeops"
)

// Node is a file of the fake device.
type Node struct {
	Dir    bool
	Data   []byte
	Mode   string
	MTime  int64
	Target string // a symlink's target
	UID    int
	GID    int
	// Changed is set for what a session added or changed.
	Changed bool
}

// LogLine is a line of the fake device's log.
type LogLine struct {
	Service, Time, Level, Text string
	PID                        int
}

// Device is a fake device behind a Server: files in memory under the
// folders etc and usr, a session, services and a log. The ops follow
// vibe-ops' SPEC.md closely enough for the connector's tests.
type Device struct {
	mu       sync.Mutex
	Files    map[string]*Node // relative path -> node; the folders are dirs
	Active   bool
	Saved    bool
	Services map[string]string // name -> state
	Logs     []LogLine
	Platform map[string]any
	SDK      any
	// Detail adds fields to the service_status entry of a service.
	Detail map[string]map[string]any
	// Disabled is devmode.enabled false: begin and the writes answer NOT_ALLOWED.
	Disabled bool
	// Total and Allowlist are services_total and services_allowlist; Total 0 is the number of services.
	Total     int
	Allowlist bool
	// Instructions is the instructions text describe shows; nil gives null.
	Instructions          *string
	InstructionsTruncated bool
	Self                  string // the service vibe-ops refuses to stop
	// Exec answers exec; nil echoes the argv joined by spaces.
	Exec func(a Args) (any, *vibeops.Error)
	// Restarts records service_ctl and apply restarts, in order.
	Restarts []string
	image    map[string]*Node
}

// NewDevice starts a fake device on s with an image of etc and usr.
func NewDevice(s *Server) *Device {
	d := &Device{
		Files:    map[string]*Node{"etc": {Dir: true, Mode: "0755"}, "usr": {Dir: true, Mode: "0755"}},
		Services: map[string]string{},
		Platform: map[string]any{"id": "poky", "version_id": "1.2", "pretty_name": "Poky 1.2", "arch": "x86_64", "libc": "glibc", "init": "systemd", "uname": map[string]any{"sysname": "Linux", "release": "6.1"}},
		Self:     "vibe-ops.service",
	}
	for op, h := range map[string]Handler{
		"describe": d.describe, "begin": d.begin, "end": d.end, "reset": d.reset,
		"ls": d.locked(d.ls), "stat": d.locked(d.stat), "get": d.locked(d.get),
		"put": d.session(d.put), "rm": d.session(d.rm), "mkdir": d.session(d.mkdir),
		"apply": d.apply, "service_status": d.serviceStatus, "service_ctl": d.serviceCtl,
		"exec": d.exec, "logs": d.logs, "hash": d.locked(d.hash), "tree": d.locked(d.tree),
	} {
		s.Handle(op, h)
	}
	return d
}

// Put adds a file of the image.
func (d *Device) Put(p string, data []byte, mode string) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.mkparents(p)
	d.Files[p] = &Node{Data: data, Mode: mode, MTime: 1700000000}
}

// Link adds a symlink of the image.
func (d *Device) Link(p, target string) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.mkparents(p)
	d.Files[p] = &Node{Target: target, Mode: "0777", MTime: 1700000000}
}

// File is the content of p, and whether it is there.
func (d *Device) File(p string) ([]byte, bool) {
	d.mu.Lock()
	defer d.mu.Unlock()
	n, ok := d.Files[p]
	if !ok || n.Dir {
		return nil, false
	}
	return n.Data, true
}

// Node is the node at p, nil when there is none.
func (d *Device) Node(p string) *Node {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.Files[p]
}

func (d *Device) mkparents(p string) {
	for dir := path.Dir(p); dir != "." && dir != "/"; dir = path.Dir(dir) {
		if _, ok := d.Files[dir]; !ok {
			d.Files[dir] = &Node{Dir: true, Mode: "0755", MTime: 1700000000}
		}
	}
}

func fail(code, format string, a ...any) *vibeops.Error {
	return &vibeops.Error{Code: code, Message: fmt.Sprintf(format, a...)}
}

func (d *Device) locked(h Handler) Handler {
	return func(a Args) (any, *vibeops.Error) {
		d.mu.Lock()
		defer d.mu.Unlock()
		return h(a)
	}
}

func (d *Device) session(h Handler) Handler {
	return d.locked(func(a Args) (any, *vibeops.Error) {
		if d.Disabled {
			return nil, fail(vibeops.CodeNotAllowed, "devmode is turned off in the config")
		}
		if !d.Active {
			return nil, fail(vibeops.CodeNotInDevmode, "no session is on: call begin first")
		}
		return h(a)
	})
}

// rel checks a path as vibe-ops does: relative, no .., under etc or usr
// (or the root itself for reads).
func rel(p string, write bool) (string, *vibeops.Error) {
	if strings.HasPrefix(p, "/") || strings.Contains("/"+p+"/", "/../") {
		return "", fail(vibeops.CodeInvalidPath, "%s is not a relative path inside the root", p)
	}
	p = path.Clean("/" + p)[1:]
	if p == "" {
		if write {
			return "", fail(vibeops.CodePermissionDenied, "the root cannot be changed")
		}
		return ".", nil
	}
	top, _, _ := strings.Cut(p, "/")
	if top != "etc" && top != "usr" {
		return "", fail(vibeops.CodeInvalidPath, "%s is outside the devmode folders", p)
	}
	return p, nil
}

func (d *Device) entry(name, p string) map[string]any {
	n := d.Files[p]
	origin := "image"
	if d.Active && n.Changed {
		origin = "changed"
	}
	e := map[string]any{"name": name, "size": len(n.Data), "mode": n.Mode, "mtime": n.MTime, "uid": n.UID, "gid": n.GID, "origin": origin}
	switch {
	case n.Dir:
		e["type"], e["size"] = "dir", 4096
	case n.Target != "":
		e["type"], e["target"], e["size"] = "symlink", n.Target, len(n.Target)
	default:
		e["type"] = "file"
	}
	return e
}

func (d *Device) children(dir string) []string {
	var out []string
	for p := range d.Files {
		if (dir == "." && !strings.Contains(p, "/")) || (dir != "." && path.Dir(p) == dir) {
			out = append(out, p)
		}
	}
	sort.Strings(out)
	return out
}

func (d *Device) describe(Args) (any, *vibeops.Error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	var svcs []map[string]any
	for _, n := range d.serviceNames() {
		svcs = append(svcs, map[string]any{"name": n, "state": d.Services[n]})
	}
	out := map[string]any{
		"platform": d.Platform,
		"devmode":  map[string]any{"enabled": !d.Disabled, "active": d.Active, "saved": d.Saved, "folders": []string{"/etc", "/usr"}},
		"roots":    []string{"/"}, "services": svcs, "sdk": d.SDK,
		"services_total": max(d.Total, len(svcs)), "services_allowlist": d.Allowlist,
		"instructions": nil,
	}
	if d.Instructions != nil {
		out["instructions"] = *d.Instructions
	}
	if d.InstructionsTruncated {
		out["instructions_truncated"] = true
	}
	return out, nil
}

func (d *Device) serviceNames() []string {
	var names []string
	for n := range d.Services {
		names = append(names, n)
	}
	sort.Strings(names)
	return names
}

func clone(m map[string]*Node) map[string]*Node {
	out := map[string]*Node{}
	for k, v := range m {
		c := *v
		out[k] = &c
	}
	return out
}

func (d *Device) begin(a Args) (any, *vibeops.Error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.Disabled {
		return nil, fail(vibeops.CodeNotAllowed, "devmode is turned off in the config")
	}
	if !d.Active {
		d.image = clone(d.Files)
		d.Active, d.Saved = true, false
	}
	return map[string]any{"active": true}, nil
}

func (d *Device) end(a Args) (any, *vibeops.Error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	mode := a.Str("mode")
	if mode != "discard" && mode != "keep" {
		return nil, fail(vibeops.CodeInvalidArgument, "mode must be discard or keep")
	}
	if !d.Active {
		return nil, fail(vibeops.CodeNotInDevmode, "no session is on: call begin first")
	}
	if mode == "discard" {
		d.Files, d.Active = d.image, false
	}
	return map[string]any{"active": d.Active}, nil
}

func (d *Device) reset(Args) (any, *vibeops.Error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if !d.Active {
		return nil, fail(vibeops.CodeNotInDevmode, "no session is on: call begin first")
	}
	d.Files = clone(d.image)
	return map[string]any{"active": true}, nil
}

func (d *Device) ls(a Args) (any, *vibeops.Error) {
	p, e := rel(a.Str("path"), false)
	if e != nil {
		return nil, e
	}
	if n, ok := d.Files[p]; p != "." && !ok {
		return nil, fail(vibeops.CodeNotFound, "%s: No such file or directory", p)
	} else if ok && !n.Dir {
		return nil, fail(vibeops.CodeInvalidPath, "%s: Not a directory", p)
	}
	entries := []any{}
	for _, c := range d.children(p) {
		entries = append(entries, d.entry(path.Base(c), c))
	}
	return map[string]any{"path": p, "entries": entries}, nil
}

func (d *Device) stat(a Args) (any, *vibeops.Error) {
	p, e := rel(a.Str("path"), false)
	if e != nil {
		return nil, e
	}
	if _, ok := d.Files[p]; !ok {
		return nil, fail(vibeops.CodeNotFound, "%s: No such file or directory", p)
	}
	return d.entry(path.Base(p), p), nil
}

func (d *Device) get(a Args) (any, *vibeops.Error) {
	p, e := rel(a.Str("path"), false)
	if e != nil {
		return nil, e
	}
	n, ok := d.Files[p]
	if ok && n.Target != "" {
		n, ok = d.Files[path.Join(path.Dir(p), n.Target)]
	}
	if !ok {
		return nil, fail(vibeops.CodeNotFound, "%s: No such file or directory", p)
	}
	if n.Dir {
		return nil, fail(vibeops.CodeInvalidPath, "%s is not a regular file", p)
	}
	off, max := a.Int("offset", 0), a.Int("max", 1<<20)
	off = min(off, len(n.Data))
	b := n.Data[off:min(off+min(max, 1<<20), len(n.Data))]
	out := map[string]any{"path": p, "size": len(n.Data), "offset": off, "length": len(b), "eof": off+len(b) >= len(n.Data)}
	if utf8.Valid(b) {
		out["text"] = string(b)
	} else {
		out["base64"] = base64.StdEncoding.EncodeToString(b)
	}
	return out, nil
}

func (d *Device) put(a Args) (any, *vibeops.Error) {
	p, e := rel(a.Str("path"), true)
	if e != nil {
		return nil, e
	}
	var data []byte
	switch {
	case a["text"] != nil:
		data = []byte(a.Str("text"))
	case a["base64"] != nil:
		b, err := base64.StdEncoding.DecodeString(a.Str("base64"))
		if err != nil {
			return nil, fail(vibeops.CodeInvalidArgument, "base64 is not valid")
		}
		data = b
	case a["file"] != nil:
		b, err := os.ReadFile(a.Str("file"))
		if err != nil {
			return nil, fail(vibeops.CodeNotFound, "%v", err)
		}
		data = b
	default:
		return nil, fail(vibeops.CodeInvalidArgument, "give exactly one of text, base64 and file")
	}
	for dir := path.Dir(p); dir != "."; dir = path.Dir(dir) {
		if n, ok := d.Files[dir]; ok && !n.Dir {
			return nil, fail(vibeops.CodeFailed, "%s: File exists", dir)
		}
	}
	if n, ok := d.Files[p]; ok && n.Dir {
		return nil, fail(vibeops.CodeInvalidPath, "%s: Is a directory", p)
	}
	mode := a.Str("mode")
	if mode == "" {
		mode = "0644"
		if n, ok := d.Files[p]; ok {
			mode = n.Mode
		}
	}
	d.mkparents(p)
	n := &Node{Data: data, Mode: mode, MTime: 1700000100, Changed: true}
	if old, ok := d.Files[p]; ok {
		n.UID, n.GID = old.UID, old.GID
	}
	n.UID, n.GID = a.Int("uid", n.UID), a.Int("gid", n.GID)
	d.Files[p] = n
	return map[string]any{"path": p, "size": len(data)}, nil
}

func (d *Device) rm(a Args) (any, *vibeops.Error) {
	p, e := rel(a.Str("path"), true)
	if e != nil {
		return nil, e
	}
	n, ok := d.Files[p]
	if !ok && a.Bool("missing_ok") {
		return map[string]any{"path": p}, nil
	}
	if !ok {
		return nil, fail(vibeops.CodeNotFound, "%s: No such file or directory", p)
	}
	if n.Dir && len(d.children(p)) > 0 && !a.Bool("recursive") {
		return nil, fail(vibeops.CodeFailed, "%s: Directory not empty", p)
	}
	for k := range d.Files {
		if k == p || strings.HasPrefix(k, p+"/") {
			delete(d.Files, k)
		}
	}
	return map[string]any{"path": p}, nil
}

func (d *Device) mkdir(a Args) (any, *vibeops.Error) {
	p, e := rel(a.Str("path"), true)
	if e != nil {
		return nil, e
	}
	if _, ok := d.Files[p]; ok && !a.Bool("parents") {
		return nil, fail(vibeops.CodeFailed, "%s: File exists", p)
	}
	if _, ok := d.Files[path.Dir(p)]; !ok && !a.Bool("parents") {
		return nil, fail(vibeops.CodeNotFound, "%s: No such file or directory", p)
	}
	d.mkparents(p + "/x")
	n := d.Files[p]
	n.Changed, n.UID, n.GID = true, a.Int("uid", 0), a.Int("gid", 0)
	if m := a.Str("mode"); m != "" {
		n.Mode = m
	}
	return map[string]any{"path": p}, nil
}

func (d *Device) untar(a Args) (any, *vibeops.Error) {
	f, err := os.Open(a.Str("file"))
	if err != nil {
		return nil, fail(vibeops.CodeNotFound, "%v", err)
	}
	defer func() { _ = f.Close() }()
	var r io.Reader = f
	if gz, err := gzip.NewReader(f); err == nil {
		r = gz
	} else {
		_, _ = f.Seek(0, 0)
	}
	dest := a.Str("dest")
	tr, n := tar.NewReader(r), 0
	for {
		h, err := tr.Next()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return nil, fail(vibeops.CodeFailed, "tar cannot list %s", a.Str("file"))
		}
		name := h.Name
		for i := 0; i < a.Int("strip", 0) && name != ""; i++ {
			_, name, _ = strings.Cut(name, "/")
		}
		if name == "" {
			continue
		}
		p, e := rel(path.Join(dest, name), h.Typeflag != tar.TypeDir)
		if e != nil {
			return nil, e
		}
		n++
		if h.Typeflag == tar.TypeDir {
			d.mkparents(p + "/x")
			continue
		}
		b, _ := io.ReadAll(tr)
		d.mkparents(p)
		d.Files[p] = &Node{Data: b, Mode: fmt.Sprintf("0%o", h.Mode&0o7777), MTime: 1700000200, Changed: true}
	}
	return map[string]any{"dest": dest, "entries": n}, nil
}

func (d *Device) apply(a Args) (any, *vibeops.Error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.Disabled {
		return nil, fail(vibeops.CodeNotAllowed, "devmode is turned off in the config")
	}
	if !d.Active {
		return nil, fail(vibeops.CodeNotInDevmode, "no session is on: call begin first")
	}
	opsList, _ := a["ops"].([]any)
	results := []any{}
	for i, raw := range opsList {
		o, _ := raw.(map[string]any)
		oa := Args(o)
		h := map[string]Handler{"ls": d.ls, "stat": d.stat, "get": d.get, "put": d.put, "rm": d.rm, "mkdir": d.mkdir, "untar": d.untar, "mv": d.mv, "chmod": d.chmod, "symlink": d.symlink}[oa.Str("op")]
		if h == nil {
			e := fail(vibeops.CodeInvalidArgument, "op %d has no known op name", i)
			e.Index = &i
			return nil, e
		}
		r, e := h(oa)
		if e != nil {
			e.Index = &i
			return nil, e
		}
		results = append(results, r)
	}
	restarted := []any{}
	list, _ := a["restart"].([]any)
	for _, n := range list {
		name, _ := n.(string)
		r, e := d.ctl(name, "restart")
		if e != nil {
			return nil, fail(e.Code, "the ops were applied, but restarting %s failed: %s", name, e.Message)
		}
		restarted = append(restarted, r)
	}
	return map[string]any{"results": results, "restarted": restarted}, nil
}

func (d *Device) serviceStatus(a Args) (any, *vibeops.Error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	list := []any{}
	if n := a.Str("service"); n != "" {
		_, ok := d.Services[n]
		if !ok {
			return nil, fail(vibeops.CodeNotFound, "service %s not found", n)
		}
		list = append(list, d.serviceEntry(n))
	} else {
		for _, n := range d.serviceNames() {
			list = append(list, d.serviceEntry(n))
		}
	}
	return map[string]any{"services": list}, nil
}

func (d *Device) ctl(name, action string) (map[string]any, *vibeops.Error) {
	if _, ok := d.Services[name]; !ok {
		return nil, fail(vibeops.CodeNotFound, "service %s not found", name)
	}
	if name == d.Self && action != "start" {
		return nil, fail(vibeops.CodePermissionDenied, "%s is vibe-ops itself", name)
	}
	d.Restarts = append(d.Restarts, action+" "+name)
	st := "started"
	if action == "stop" {
		st = "stopped"
	}
	d.Services[name] = st
	return map[string]any{"name": name, "state": st, "action": action}, nil
}

func (d *Device) serviceCtl(a Args) (any, *vibeops.Error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if !d.Active {
		return nil, fail(vibeops.CodeNotInDevmode, "no session is on: call begin first")
	}
	switch a.Str("action") {
	case "start", "stop", "restart":
	default:
		return nil, fail(vibeops.CodeInvalidArgument, "action must be start, stop or restart")
	}
	return d.ctl(a.Str("service"), a.Str("action"))
}

func (d *Device) exec(a Args) (any, *vibeops.Error) {
	if d.Exec != nil {
		return d.Exec(a)
	}
	var argv []string
	list, _ := a["argv"].([]any)
	for _, v := range list {
		s, _ := v.(string)
		argv = append(argv, s)
	}
	if len(argv) == 0 {
		return nil, fail(vibeops.CodeInvalidArgument, "argv must be a non-empty array of strings")
	}
	if strings.HasPrefix(argv[0], "/no/") {
		return nil, fail(vibeops.CodeNotFound, "%s: No such file or directory", argv[0])
	}
	stdin := []byte(a.Str("stdin"))
	if a["stdin_base64"] != nil {
		b, err := base64.StdEncoding.DecodeString(a.Str("stdin_base64"))
		if err != nil {
			return nil, fail(vibeops.CodeInvalidArgument, "stdin_base64 is not valid")
		}
		stdin = b
	}
	out := append([]byte(strings.Join(argv, " ")), stdin...)
	res := map[string]any{"exit_code": 0, "signal": 0, "timed_out": false, "stderr": "", "stdout_truncated": false, "stderr_truncated": false}
	if utf8.Valid(out) {
		res["stdout"] = string(out)
	} else {
		res["stdout_base64"] = base64.StdEncoding.EncodeToString(out)
	}
	return res, nil
}

// logs hands out the lines of the service (all for none); a cursor is the
// index of the next line, "c<n>".
func (d *Device) logs(a Args) (any, *vibeops.Error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	svc := a.Str("service")
	start := 0
	if c := a.Str("cursor"); c != "" {
		if _, err := fmt.Sscanf(c, "c%d", &start); err != nil {
			return nil, fail(vibeops.CodeFailed, "journalctl failed: bad cursor")
		}
	}
	var picked []int
	for i := start; i < len(d.Logs); i++ {
		if svc == "" || d.Logs[i].Service == svc {
			picked = append(picked, i)
		}
	}
	if a.Str("cursor") == "" {
		picked = picked[max(len(picked)-a.Int("tail", 100), 0):]
	}
	picked = picked[:min(len(picked), 1000)]
	lines := []any{}
	for _, i := range picked {
		l := d.Logs[i]
		line := map[string]any{"cursor": fmt.Sprintf("c%d", i+1), "time": l.Time, "level": l.Level, "text": l.Text}
		if l.Service != "" {
			line["service"] = l.Service
		}
		if l.PID != 0 {
			line["pid"] = l.PID
		}
		lines = append(lines, line)
	}
	next := len(d.Logs)
	if len(picked) == 1000 {
		next = picked[len(picked)-1] + 1
	}
	return map[string]any{"lines": lines, "cursor": fmt.Sprintf("c%d", next)}, nil
}

func (d *Device) serviceEntry(name string) map[string]any {
	e := map[string]any{"name": name, "state": d.Services[name]}
	for k, v := range d.Detail[name] {
		e[k] = v
	}
	return e
}

func (d *Device) mv(a Args) (any, *vibeops.Error) {
	from, e := rel(a.Str("from"), true)
	if e != nil {
		return nil, e
	}
	to, e := rel(a.Str("to"), true)
	if e != nil {
		return nil, e
	}
	n, ok := d.Files[from]
	if !ok {
		return nil, fail(vibeops.CodeNotFound, "%s: No such file or directory", from)
	}
	delete(d.Files, from)
	d.mkparents(to)
	n.Changed = true
	d.Files[to] = n
	return map[string]any{"path": to, "from": from}, nil
}

func (d *Device) chmod(a Args) (any, *vibeops.Error) {
	p, e := rel(a.Str("path"), true)
	if e != nil {
		return nil, e
	}
	n, ok := d.Files[p]
	if !ok {
		return nil, fail(vibeops.CodeNotFound, "%s: No such file or directory", p)
	}
	n.Mode, n.Changed = a.Str("mode"), true
	return map[string]any{"path": p}, nil
}

func (d *Device) symlink(a Args) (any, *vibeops.Error) {
	p, e := rel(a.Str("path"), true)
	if e != nil {
		return nil, e
	}
	d.mkparents(p)
	d.Files[p] = &Node{Target: a.Str("target"), Mode: "0777", MTime: 1700000100, Changed: true, UID: a.Int("uid", 0), GID: a.Int("gid", 0)}
	return map[string]any{"path": p}, nil
}

func (d *Device) hash(a Args) (any, *vibeops.Error) {
	p, e := rel(a.Str("path"), false)
	if e != nil {
		return nil, e
	}
	n, ok := d.Files[p]
	if !ok {
		return nil, fail(vibeops.CodeNotFound, "%s: No such file or directory", p)
	}
	if n.Dir {
		return nil, fail(vibeops.CodeInvalidPath, "%s is not a regular file", p)
	}
	sum := sha256.Sum256(n.Data)
	return map[string]any{"path": p, "sha256": hex.EncodeToString(sum[:]), "size": len(n.Data)}, nil
}

// tree writes a tar of the folder to the file the caller gave, which is a
// file the test made in its own temp dir.
func (d *Device) tree(a Args) (any, *vibeops.Error) {
	p, e := rel(a.Str("path"), false)
	if e != nil {
		return nil, e
	}
	if p == "." {
		return nil, fail(vibeops.CodeInvalidPath, "the root is not inside a devmode folder")
	}
	if _, ok := d.Files[p]; !ok {
		return nil, fail(vibeops.CodeNotFound, "%s: No such file or directory", p)
	}
	var names []string
	for k := range d.Files {
		if k == p || strings.HasPrefix(k, p+"/") {
			names = append(names, k)
		}
	}
	sort.Strings(names)
	var buf bytes.Buffer
	tw := tar.NewWriter(&buf)
	for _, k := range names {
		n := d.Files[k]
		var mode int64
		_, _ = fmt.Sscanf(n.Mode, "0%o", &mode)
		h := &tar.Header{Name: k, Mode: mode, Uid: n.UID, Gid: n.GID, ModTime: time.Unix(n.MTime, 0)}
		switch {
		case n.Dir:
			h.Typeflag, h.Name = tar.TypeDir, k+"/"
		case n.Target != "":
			h.Typeflag, h.Linkname = tar.TypeSymlink, n.Target
		default:
			h.Typeflag, h.Size = tar.TypeReg, int64(len(n.Data))
		}
		if err := tw.WriteHeader(h); err != nil {
			return nil, fail(vibeops.CodeFailed, "%v", err)
		}
		if _, err := tw.Write(n.Data); err != nil {
			return nil, fail(vibeops.CodeFailed, "%v", err)
		}
	}
	if err := tw.Close(); err != nil {
		return nil, fail(vibeops.CodeFailed, "%v", err)
	}
	if err := os.WriteFile(a.Str("file"), buf.Bytes(), 0o600); err != nil {
		return nil, fail(vibeops.CodeFailed, "%v", err)
	}
	return map[string]any{"size": buf.Len(), "entries": len(names), "skipped": 0}, nil
}
