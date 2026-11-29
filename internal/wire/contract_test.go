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
	"archive/tar"
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"strings"
	"sync"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/pantacor/pantahub-devmode-mqtt-agent/internal/commands"
	"github.com/pantacor/pantahub-devmode-mqtt-agent/internal/vibeops"
	"github.com/pantacor/pantahub-devmode-mqtt-agent/internal/vibeops/vibeopstest"
)

// fakeHub serves objects and keeps what was uploaded.
type fakeHub struct {
	mu       sync.Mutex
	objects  map[string][]byte
	uploaded map[string][]byte
}

func (h *fakeHub) DownloadObject(_ context.Context, u string, w io.Writer) (int64, error) {
	h.mu.Lock()
	b, ok := h.objects[u]
	h.mu.Unlock()
	if !ok {
		return 0, errors.New("HTTP 404")
	}
	n, err := w.Write(b)
	return int64(n), err
}

func (h *fakeHub) UploadObject(_ context.Context, u string, body io.Reader, _ int64) error {
	b, err := io.ReadAll(body)
	if err != nil {
		return err
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	h.uploaded[u] = b
	return nil
}

func newTest(t *testing.T) (*Connector, *vibeopstest.Server, *vibeopstest.Device, *fakeHub) {
	t.Helper()
	s := vibeopstest.New(t)
	d := vibeopstest.NewDevice(s)
	h := &fakeHub{objects: map[string][]byte{}, uploaded: map[string][]byte{}}
	tmp := t.TempDir()
	c := New(Options{Ops: s.Client(), Objects: h, HubHost: "hub.test", TempDir: tmp, Self: []string{"pantahub-devmode-agent.service"}})
	t.Cleanup(func() {
		c.Close()
		// downloaded objects are gone once a command ends
		if left, _ := os.ReadDir(tmp); len(left) != 0 {
			t.Errorf("temp files left: %v", left)
		}
	})
	return c, s, d, h
}

func send(t *testing.T, c *Connector, cmd string, a any) (commands.Result, map[string]any) {
	t.Helper()
	b, _ := json.Marshal(a)
	res := c.Do(context.Background(), commands.Request{ID: "1", Cmd: cmd, Args: b})
	var out map[string]any
	if err := json.Unmarshal(res.Output, &out); err != nil {
		t.Fatalf("%s: %s", cmd, res.Output)
	}
	return res, out
}

func result(out map[string]any) map[string]any { m, _ := out["result"].(map[string]any); return m }

func list(v any) []any { l, _ := v.([]any); return l }

func field(m map[string]any, keys ...string) any {
	var v any = m
	for _, k := range keys {
		mm, _ := v.(map[string]any)
		v = mm[k]
	}
	return v
}

func sum(b []byte) string { h := sha256.Sum256(b); return hex.EncodeToString(h[:]) }

// The Hub contract: every command's result fields the Hub reads or hands on
// to its MCP tools, answered through vibe-ops.
func TestHubContract(t *testing.T) {
	c, srv, d, hub := newTest(t)
	d.Services = map[string]string{"web.service": "started", "bad.service": "failed", "idle.service": "stopped"}
	d.Detail = map[string]map[string]any{
		"web.service": {"description": "Web server", "sub_state": "running", "main_pid": 42, "n_restarts": 2, "since": "Tue 2026-11-24 10:00:00 UTC"},
	}
	d.SDK = map[string]any{"name": "poky-glibc", "version": "5.0", "machine": "qemux86-64"}
	d.Logs = []vibeopstest.LogLine{
		{Service: "web.service", Time: "2023-11-14T22:13:20Z", Level: "info", Text: "hello"},
		{Service: "web.service", Time: "2023-11-14T22:13:21Z", Level: "err", Text: "boom"},
		{Service: "pantahub-devmode-agent.service", PID: 99, Time: "2023-11-14T22:13:21Z", Level: "err", Text: "own boom"},
	}
	d.Put("etc/app/web.conf", []byte("port=80\n"), "0644")
	d.Put("etc/app/bin.dat", []byte{0xff, 0xfe, 0x00, 0x01}, "0600")
	d.Link("etc/app/link", "web.conf")

	call := func(cmd string, args any) (commands.Result, map[string]any) { return send(t, c, cmd, args) }
	ok := func(cmd string, args any) map[string]any {
		t.Helper()
		res, out := send(t, c, cmd, args)
		if res.Status != commands.StatusOK {
			t.Fatalf("%s %v: %s", cmd, args, res.Output)
		}
		return out
	}
	fail := func(cmd string, args any, code string) {
		t.Helper()
		res, out := send(t, c, cmd, args)
		if res.Status != commands.StatusError || field(out, "error", "code") != code {
			t.Fatalf("%s %v: want %s, got %s", cmd, args, code, res.Output)
		}
	}
	web := "web.service"

	// reading needs no session
	if r := result(ok("LS", map[string]any{"container": web, "path": "etc/app"})); len(list(r["entries"])) == 0 {
		t.Fatalf("LS outside a session: %v", r)
	}
	ok("GET_FILE", map[string]any{"container": web, "path": "etc/app/web.conf"})
	// commands that change things need devmode
	fail("DEV_END", map[string]any{"mode": "discard"}, "NOT_IN_DEV_MODE")
	fail("DEV_END", map[string]any{"mode": "later"}, "INVALID_ARGUMENT")
	fail("APPLY_CHANGES", map[string]any{"container": web, "ops": []map[string]any{{"op": "mkdir", "path": "etc/a"}}}, "NOT_IN_DEV_MODE")

	// DEV_BEGIN
	out := ok("DEV_BEGIN", map[string]any{"resume": false})
	r := result(out)
	if r["rebooting"] != false || r["on_device"] != "devmode/system" || r["base"] != "1.2" || r["resumed"] != false {
		t.Fatalf("DEV_BEGIN: %v", r)
	}
	if cs := list(r["containers"]); len(cs) != 3 || field(cs[0].(map[string]any), "name") != "bad.service" {
		t.Fatalf("DEV_BEGIN containers: %v", r["containers"])
	}
	if s, _ := out["cursor"].(string); s == "" {
		t.Fatalf("DEV_BEGIN cursor: %v", out)
	}
	fail("DEV_BEGIN", map[string]any{"base": "9"}, "NOT_FOUND")

	// DEVMODE_STATUS
	r = result(ok("DEVMODE_STATUS", map[string]any{}))
	if r["devmode"] != true || r["enabled"] != true || r["active"] != true || r["on_device"] != "devmode/system" || r["base"] != "1.2" {
		t.Fatalf("DEVMODE_STATUS: %v", r)
	}
	if field(r, "sdk", "kind") != "image" || field(r, "sdk", "name") != "poky-glibc" || field(r, "sdk", "version") != "5.0" {
		t.Fatalf("DEVMODE_STATUS sdk: %v", r["sdk"])
	}

	// LIST_REVISIONS
	r = result(ok("LIST_REVISIONS", map[string]any{}))
	revs := list(r["revisions"])
	if len(revs) != 1 || r["committed"] != "1.2" || r["running"] != "1.2" {
		t.Fatalf("LIST_REVISIONS: %v", r)
	}
	rev := revs[0].(map[string]any)
	if rev["revision"] != "1.2" || rev["running"] != true || rev["committed"] != true || rev["devmode"] != false ||
		rev["can_be_base"] != true || rev["status"] != "DONE" {
		t.Fatalf("LIST_REVISIONS revision: %v", rev)
	}

	// LS
	r = result(ok("LS", map[string]any{"container": web, "path": "etc/app"}))
	byPath := map[string]map[string]any{}
	for _, e := range list(r["entries"]) {
		em := e.(map[string]any)
		byPath[em["path"].(string)] = em
	}
	conf := byPath["etc/app/web.conf"]
	if conf == nil || conf["type"] != "file" || conf["size"] != float64(8) || conf["mode"] != "0644" || conf["mtime"] != "2023-11-14T22:13:20Z" {
		t.Fatalf("LS web.conf: %v", byPath)
	}
	if conf["uid"] != float64(0) || conf["gid"] != float64(0) || conf["origin"] != "image" {
		t.Fatalf("LS owner and origin: %v", conf)
	}
	if l := byPath["etc/app/link"]; l == nil || l["type"] != "symlink" || l["target"] != "web.conf" {
		t.Fatalf("LS link: %v", byPath["etc/app/link"])
	}
	r = result(ok("LS", map[string]any{"container": web, "path": ".", "recursive": true, "max_entries": 2}))
	if len(list(r["entries"])) != 2 || r["next_page"] == nil {
		t.Fatalf("LS paging: %v", r)
	}
	first := list(r["entries"])
	r = result(ok("LS", map[string]any{"container": web, "path": ".", "recursive": true, "max_entries": 2, "page": r["next_page"]}))
	if e := list(r["entries"]); len(e) == 0 || e[0].(map[string]any)["path"] == first[1].(map[string]any)["path"] {
		t.Fatalf("LS next page: %v", r)
	}
	fail("LS", map[string]any{"container": web, "path": "etc/nope"}, "NOT_FOUND")
	fail("LS", map[string]any{"container": web, "path": "../etc"}, "INVALID_PATH")
	fail("LS", map[string]any{"container": web, "path": "var/other"}, "INVALID_PATH")

	// STAT
	res, _ := call("STAT", map[string]any{"container": web, "paths": []string{"etc/app/web.conf", "etc/app/nope", "etc/app"}})
	var st struct{ Result []map[string]any }
	_ = json.Unmarshal(res.Output, &st)
	if len(st.Result) != 3 || st.Result[0]["exists"] != true || st.Result[0]["type"] != "file" || st.Result[0]["size"] != float64(8) ||
		st.Result[0]["mtime"] == nil || st.Result[1]["exists"] != false || st.Result[2]["type"] != "dir" {
		t.Fatalf("STAT: %s", res.Output)
	}

	// HASH and the sha256 of GET_FILE come from vibe-ops' hash
	want := sum([]byte("port=80\n"))
	r = result(ok("HASH", map[string]any{"container": web, "paths": []string{"etc/app/web.conf"}}))
	e0 := list(r["entries"])
	if len(e0) != 1 || field(e0[0].(map[string]any), "sha256") != want || field(e0[0].(map[string]any), "size") != float64(8) || r["truncated"] != false {
		t.Fatalf("HASH paths: %v", r)
	}
	r = result(ok("HASH", map[string]any{"container": web, "dir": "etc/app"}))
	if len(list(r["entries"])) != 3 {
		t.Fatalf("HASH dir: %v", r)
	}
	r = result(ok("HASH", map[string]any{"container": web, "dir": "etc/app", "max_bytes": 1}))
	if r["truncated"] != true || r["next_page"] == nil || len(list(r["entries"])) == 0 {
		t.Fatalf("HASH max_bytes: %v", r)
	}
	fail("HASH", map[string]any{"container": web}, "INVALID_ARGUMENT")

	// GET_FILE inline, in parts, binary, hash only
	r = result(ok("GET_FILE", map[string]any{"container": web, "path": "etc/app/web.conf"}))
	if r["text"] != "port=80\n" || r["size"] != float64(8) || r["offset"] != float64(0) || r["bytes"] != float64(8) || r["eof"] != true || r["sha256"] != want {
		t.Fatalf("GET_FILE text: %v", r)
	}
	r = result(ok("GET_FILE", map[string]any{"container": web, "path": "etc/app/web.conf", "offset": 2, "max_bytes": 3}))
	if r["text"] != "rt=" || r["eof"] != false || r["bytes"] != float64(3) || r["sha256"] != want {
		t.Fatalf("GET_FILE part: %v", r)
	}
	r = result(ok("GET_FILE", map[string]any{"container": web, "path": "etc/app/bin.dat"}))
	if r["base64"] != base64.StdEncoding.EncodeToString([]byte{0xff, 0xfe, 0, 1}) || r["text"] != nil {
		t.Fatalf("GET_FILE binary: %v", r)
	}
	r = result(ok("GET_FILE", map[string]any{"container": web, "path": "etc/app/web.conf", "hash_only": true}))
	if r["sha256"] != want || r["size"] != float64(8) {
		t.Fatalf("GET_FILE hash_only: %v", r)
	}
	if len(srv.CallsOf("hash")) == 0 {
		t.Fatal("no hash op was used")
	}
	fail("GET_FILE", map[string]any{"container": web, "path": "etc/app"}, "INVALID_PATH")
	fail("GET_FILE", map[string]any{"container": web, "path": "etc/app/nope"}, "NOT_FOUND")

	// PUT_FILE uploads a file to the Hub's signed URL
	r = result(ok("PUT_FILE", map[string]any{"container": web, "path": "etc/app/web.conf", "sha256": want, "put_url": "https://hub.test/put/1"}))
	if r["sha256"] != want || r["size"] != float64(8) || string(hub.uploaded["https://hub.test/put/1"]) != "port=80\n" {
		t.Fatalf("PUT_FILE: %v", r)
	}
	fail("PUT_FILE", map[string]any{"container": web, "path": "etc/app/web.conf", "sha256": sum([]byte("other")), "put_url": "https://hub.test/put/2"}, "CHANGED_DURING_READ")
	fail("PUT_FILE", map[string]any{"container": web, "path": "etc/app/web.conf"}, "INVALID_ARGUMENT")

	// APPLY_CHANGES: inline, from a Hub object, a bundle, rm of a missing path
	srcBody := []byte("from the hub\n")
	hub.objects["https://hub.test/objects/s1"] = srcBody
	var tb bytes.Buffer
	tw := tar.NewWriter(&tb)
	_ = tw.WriteHeader(&tar.Header{Name: "etc/bundled/conf", Mode: 0o640, Size: 3, Typeflag: tar.TypeReg})
	_, _ = tw.Write([]byte("b=1"))
	_ = tw.Close()
	hub.objects["https://hub.test/objects/bundle"] = tb.Bytes()
	apply := map[string]any{"container": web, "apply_id": "a1", "restart": true, "ops": []map[string]any{
		{"op": "mkdir", "path": "etc/new"},
		{"op": "put", "path": "etc/new/text", "text": "hi\n", "mode": "0600"},
		{"op": "put", "path": "etc/new/b64", "base64": base64.StdEncoding.EncodeToString([]byte("b64"))},
		{"op": "put", "path": "etc/new/src", "source": map[string]any{"sha256": sum(srcBody)}},
		{"op": "rm", "path": "etc/new/gone"},
		{"op": "rm", "path": "etc/new/b64"},
	}, "sources": map[string]any{sum(srcBody): map[string]any{"url": "https://hub.test/objects/s1", "size": len(srcBody)}},
		"bundle": map[string]any{"sha256": sum(tb.Bytes()), "size": tb.Len(), "url": "https://hub.test/objects/bundle"}}
	out = ok("APPLY_CHANGES", apply)
	r = result(out)
	if r["apply_id"] != "a1" || r["applied"] != float64(7) || r["restarted"] != true || r["rebooting"] != false || r["started"] != true {
		t.Fatalf("APPLY_CHANGES: %v", r)
	}
	if w := list(r["warnings"]); len(w) != 1 || !strings.Contains(w[0].(string), "etc/new/gone was not there") {
		t.Fatalf("APPLY_CHANGES warnings: %v", r["warnings"])
	}
	if s, _ := out["cursor"].(string); s == "" {
		t.Fatalf("APPLY_CHANGES cursor: %v", out)
	}
	for p, want := range map[string]string{"etc/new/text": "hi\n", "etc/new/src": "from the hub\n", "etc/bundled/conf": "b=1"} {
		if b, _ := d.File(p); string(b) != want {
			t.Fatalf("%s holds %q", p, b)
		}
	}
	if _, there := d.File("etc/new/b64"); there {
		t.Fatal("rm did not remove the file")
	}
	if n := d.Node("etc/new/text"); n.Mode != "0600" {
		t.Fatalf("mode %v", n.Mode)
	}
	// the object went to vibe-ops as a local file
	var putFile string
	for _, a := range srv.CallsOf("apply") {
		for _, o := range a["ops"].([]any) {
			if om := o.(map[string]any); om["path"] == "etc/new/src" {
				putFile, _ = om["file"].(string)
			}
		}
	}
	if putFile == "" {
		t.Fatal("the source was not handed over as a file")
	}
	if !strings.Contains(strings.Join(d.Restarts, ","), "restart web.service") {
		t.Fatalf("no restart: %v", d.Restarts)
	}
	// without restart nothing restarts and the flags say so
	r = result(ok("APPLY_CHANGES", map[string]any{"container": web, "ops": []map[string]any{{"op": "mkdir", "path": "etc/x", "mode": "0700"}, {"op": "rmdir", "path": "etc/x"}}}))
	if r["restarted"] != false || r["rebooting"] != false || r["started"] != nil || r["apply_id"] == "" || r["warnings"] != nil {
		t.Fatalf("APPLY_CHANGES without restart: %v", r)
	}
	// mv, chmod, symlink, owners, a mode on mkdir and strip go to vibe-ops
	var tb2 bytes.Buffer
	tw2 := tar.NewWriter(&tb2)
	_ = tw2.WriteHeader(&tar.Header{Name: "pkg/etc/stripped", Mode: 0o644, Size: 2, Typeflag: tar.TypeReg})
	_, _ = tw2.Write([]byte("s1"))
	_ = tw2.Close()
	hub.objects["https://hub.test/objects/strip"] = tb2.Bytes()
	r = result(ok("APPLY_CHANGES", map[string]any{"container": web, "ops": []map[string]any{
		{"op": "mkdir", "path": "etc/own", "mode": "0700", "uid": 5, "gid": 6},
		{"op": "put", "path": "etc/own/a", "text": "a", "uid": 7, "gid": 8},
		{"op": "mv", "from": "etc/own/a", "to": "etc/own/b"},
		{"op": "chmod", "path": "etc/own/b", "mode": "0600"},
		{"op": "symlink", "path": "etc/own/l", "target": "b", "uid": 9},
		{"op": "untar", "dest": ".", "strip": 1, "source": map[string]any{"sha256": sum(tb2.Bytes()), "size": tb2.Len(), "url": "https://hub.test/objects/strip"}},
	}}))
	if r["applied"] != float64(6) || r["warnings"] != nil {
		t.Fatalf("APPLY_CHANGES mv and friends: %v", r)
	}
	if n := d.Node("etc/own"); n == nil || n.Mode != "0700" || n.UID != 5 || n.GID != 6 {
		t.Fatalf("mkdir: %+v", n)
	}
	if _, there := d.File("etc/own/a"); there {
		t.Fatal("mv left the old file")
	}
	if n := d.Node("etc/own/b"); n == nil || n.Mode != "0600" || n.UID != 7 || n.GID != 8 || string(n.Data) != "a" {
		t.Fatalf("mv, chmod and the owner: %+v", n)
	}
	if n := d.Node("etc/own/l"); n == nil || n.Target != "b" || n.UID != 9 {
		t.Fatalf("symlink: %+v", n)
	}
	if b, _ := d.File("etc/stripped"); string(b) != "s1" {
		t.Fatalf("strip: %q", b)
	}
	fail("APPLY_CHANGES", map[string]any{"container": web, "ops": []map[string]any{{"op": "rm", "path": "etc/own", "uid": 1}}}, "INVALID_ARGUMENT")
	fail("APPLY_CHANGES", map[string]any{"container": web, "ops": []map[string]any{{"op": "untar", "strip": 9, "source": map[string]any{"sha256": sum(tb2.Bytes())}}}}, "INVALID_ARGUMENT")
	// a rm of a path that is not there is a warning and goes out with missing_ok only when it is there
	r = result(ok("APPLY_CHANGES", map[string]any{"container": web, "ops": []map[string]any{{"op": "rm", "path": "etc/own/l"}, {"op": "rm", "path": "etc/own/never"}}}))
	if w := list(r["warnings"]); len(w) != 1 || !strings.Contains(w[0].(string), "etc/own/never was not there") {
		t.Fatalf("rm warnings: %v", r)
	}
	for _, a := range srv.CallsOf("apply") {
		for _, o := range a["ops"].([]any) {
			if om := o.(map[string]any); om["op"] == "rm" && om["path"] == "etc/own/never" {
				t.Fatalf("the rm of a missing path was sent: %v", om)
			}
		}
	}
	// failures: which op, and the error codes of the Hub's list
	fail("APPLY_CHANGES", map[string]any{"container": web, "ops": []map[string]any{{"op": "put", "path": "var/other/x", "text": "x"}}}, "INVALID_PATH")
	res, out = call("APPLY_CHANGES", map[string]any{"container": web, "ops": []map[string]any{{"op": "put", "path": "etc/y", "text": "y"}, {"op": "put", "path": "etc/y/x", "text": "x"}}})
	if res.Status != commands.StatusError || field(out, "error", "code") != "APPLY_FAILED" || field(out, "error", "details", "op_index") != float64(1) || field(out, "error", "details", "op") != "put" {
		t.Fatalf("write below a file: %s", res.Output)
	}
	fail("APPLY_CHANGES", map[string]any{"container": web, "ops": []map[string]any{{"op": "put", "path": "etc/new/s", "source": map[string]any{"sha256": sum([]byte("zz")), "url": "https://hub.test/objects/none", "size": 2}}}}, "OBJECT_MISSING")
	hub.objects["https://hub.test/objects/bad"] = []byte("zz")
	fail("APPLY_CHANGES", map[string]any{"container": web, "ops": []map[string]any{{"op": "put", "path": "etc/new/s", "source": map[string]any{"sha256": sum([]byte("yy")), "url": "https://hub.test/objects/bad", "size": 2}}}}, "OBJECT_MISSING")
	fail("APPLY_CHANGES", map[string]any{"container": web, "ops": []map[string]any{{"op": "put", "path": "etc/new/s", "source": map[string]any{"sha256": sum([]byte("zz")), "url": "https://evil.test/objects/bad", "size": 2}}}}, "HOST_NOT_ALLOWED")
	fail("APPLY_CHANGES", map[string]any{"container": web, "ops": []map[string]any{{"op": "fly", "path": "etc/a"}}}, "INVALID_ARGUMENT")
	for _, o := range []map[string]any{{"op": "mv", "from": "etc/a"}, {"op": "chmod", "path": "etc/a"}, {"op": "symlink", "path": "etc/a"}, {"op": "put", "path": "etc/a", "text": "x", "uid": -1}} {
		fail("APPLY_CHANGES", map[string]any{"container": web, "ops": []map[string]any{o}}, "INVALID_ARGUMENT")
	}
	fail("APPLY_CHANGES", map[string]any{"container": web, "apply_id": "never"}, "APPLY_NOT_FOUND")

	// RESET keeps devmode on and drops the changes
	r = result(ok("RESET", map[string]any{"container": web}))
	if r["reset"] != true || r["restarted"] != false || r["rebooting"] != false {
		t.Fatalf("RESET: %v", r)
	}
	if _, there := d.File("etc/new/text"); there {
		t.Fatal("RESET kept a change")
	}
	r = result(ok("RESET", map[string]any{"container": web, "restart": true}))
	if r["reset"] != true || r["restarted"] != true || r["rebooting"] != false || r["started"] != true {
		t.Fatalf("RESET restart: %v", r)
	}

	// CONTAINER_STATUS and CONTAINER_CTL
	res, _ = call("CONTAINER_STATUS", map[string]any{})
	var cs struct{ Result []map[string]any }
	_ = json.Unmarshal(res.Output, &cs)
	byName := map[string]map[string]any{}
	for _, e := range cs.Result {
		byName[e["name"].(string)] = e
	}
	if len(cs.Result) != 3 || byName["bad.service"]["status"] != "ERROR" || byName["idle.service"]["status"] != "STOPPED" || byName[web]["status"] != "STARTED" {
		t.Fatalf("CONTAINER_STATUS: %s", res.Output)
	}
	if w := byName[web]; w["description"] != "Web server" || w["active_state"] != "active" || w["sub_state"] != "running" || w["main_pid"] != float64(42) ||
		w["n_restarts"] != float64(2) || w["exec_main_start_timestamp"] != "Tue 2026-11-24 10:00:00 UTC" {
		t.Fatalf("CONTAINER_STATUS fields: %v", w)
	}
	if b := byName["bad.service"]; b["active_state"] != "failed" {
		t.Fatalf("CONTAINER_STATUS failed: %v", b)
	}
	res, _ = call("CONTAINER_STATUS", map[string]any{"container": web})
	_ = json.Unmarshal(res.Output, &cs)
	if len(cs.Result) != 1 || cs.Result[0]["name"] != web {
		t.Fatalf("CONTAINER_STATUS one: %s", res.Output)
	}
	fail("CONTAINER_STATUS", map[string]any{"container": "nope.service"}, "NOT_FOUND")
	out = ok("CONTAINER_CTL", map[string]any{"container": web, "action": "restart"})
	r = result(out)
	if r["status"] != "ok" || r["rebooting"] != false || r["started"] != true || out["cursor"] == nil {
		t.Fatalf("CONTAINER_CTL restart: %v", out)
	}
	r = result(ok("CONTAINER_CTL", map[string]any{"container": web, "action": "stop"}))
	if r["status"] != "ok" || r["rebooting"] != false {
		t.Fatalf("CONTAINER_CTL stop: %v", r)
	}
	fail("CONTAINER_CTL", map[string]any{"container": "pantahub-devmode-agent.service", "action": "stop"}, "AGENT_SELF")
	d.Services["vibe-ops.service"] = "started"
	fail("CONTAINER_CTL", map[string]any{"container": "vibe-ops.service", "action": "restart"}, "AGENT_SELF")
	fail("CONTAINER_CTL", map[string]any{"container": web, "action": "explode"}, "INVALID_ARGUMENT")
	fail("CONTAINER_CTL", map[string]any{"container": "nope.service", "action": "start"}, "NOT_FOUND")

	// EXEC
	d.Exec = func(a vibeopstest.Args) (any, *vibeops.Error) {
		if a.Str("stdin_base64") != "" {
			in, _ := base64.StdEncoding.DecodeString(a.Str("stdin_base64"))
			return map[string]any{"exit_code": 0, "signal": 0, "stdout_base64": base64.StdEncoding.EncodeToString(in), "stderr_base64": base64.StdEncoding.EncodeToString([]byte{0xfe})}, nil
		}
		env, _ := a["env"].(map[string]any)
		return map[string]any{"exit_code": 3, "signal": 0, "timed_out": false, "stdout": "out " + fmt.Sprint(env["A"]) + "\n", "stderr": "err\n"}, nil
	}
	out = ok("EXEC", map[string]any{"container": web, "argv": []string{"sh", "-c", "echo out; echo err >&2; exit 3"}, "env": map[string]string{"A": "b"}})
	r = result(out)
	if r["exit_code"] != float64(3) || r["stdout"] != "out b\n" || r["stderr"] != "err\n" || r["stdout_encoding"] != "text" ||
		r["timed_out"] != false || r["signal"] != nil || r["duration_ms"] == nil || out["cursor"] == nil {
		t.Fatalf("EXEC: %v", out)
	}
	r = result(ok("EXEC", map[string]any{"container": web, "argv": []string{"cat"}, "stdin_b64": base64.StdEncoding.EncodeToString([]byte("in"))}))
	if r["stdout"] != "in" || r["stdout_encoding"] != "text" || r["exit_code"] != float64(0) || r["stderr_encoding"] != "base64" || r["stderr"] != base64.StdEncoding.EncodeToString([]byte{0xfe}) {
		t.Fatalf("EXEC stdin: %v", r)
	}
	r = result(ok("EXEC", map[string]any{"container": web, "argv": []string{"cat"}, "stdin_b64": base64.StdEncoding.EncodeToString([]byte{0xff, 0x00, 0x01})}))
	if r["stdout"] != base64.StdEncoding.EncodeToString([]byte{0xff, 0, 1}) || r["stdout_encoding"] != "base64" {
		t.Fatalf("EXEC binary stdin: %v", r)
	}
	if a := srv.CallsOf("exec"); a[len(a)-1]["stdin_base64"] != base64.StdEncoding.EncodeToString([]byte{0xff, 0, 1}) || a[len(a)-1]["stdin"] != nil {
		t.Fatalf("stdin went as %v", a[len(a)-1])
	}
	d.Exec = func(vibeopstest.Args) (any, *vibeops.Error) {
		return map[string]any{"exit_code": -1, "signal": 9, "timed_out": true, "stdout": "0123456789", "stderr": ""}, nil
	}
	r = result(ok("EXEC", map[string]any{"container": web, "argv": []string{"sleep", "100"}, "max_output": 4}))
	if r["stdout"] != "0123" || field(r, "truncated", "stdout") != true || r["signal"] != float64(9) || r["exit_code"] != nil || r["timed_out"] != true {
		t.Fatalf("EXEC truncated: %v", r)
	}
	d.Exec = nil
	fail("EXEC", map[string]any{"container": web, "argv": []string{}}, "INVALID_ARGUMENT")
	fail("EXEC", map[string]any{"container": web, "argv": []string{"/no/such/program"}}, "INVALID_ARGUMENT")
	fail("EXEC", map[string]any{"container": web, "argv": []string{"cat"}, "stdin_b64": "!!"}, "INVALID_ARGUMENT")

	// READ_LOGS: lines with src and text, a cursor that reads on
	out = ok("READ_LOGS", map[string]any{"container": web, "tail": 5})
	r = result(out)
	lines := list(r["lines"])
	if len(lines) != 2 || field(lines[0].(map[string]any), "src") != "web.service/journal" || field(lines[0].(map[string]any), "text") != "[2023-11-14 22:13:20] hello" ||
		r["truncated"] != false || out["cursor"] == "" || out["cursor"] == nil {
		t.Fatalf("READ_LOGS: %v", out)
	}
	r = result(ok("READ_LOGS", map[string]any{"tail": 5, "level": "ERROR"}))
	lines = list(r["lines"])
	if len(lines) != 1 || field(lines[0].(map[string]any), "src") != "pantavisor/pantavisor.log" || field(lines[0].(map[string]any), "text") != "[2023-11-14 22:13:21] 99 ERROR own boom" {
		t.Fatalf("READ_LOGS device log: %v", r)
	}
	r = result(ok("READ_LOGS", map[string]any{"container": web, "grep": "BOOM", "regex": false}))
	if len(list(r["lines"])) != 1 {
		t.Fatalf("READ_LOGS grep: %v", r)
	}
	d.Logs = append(d.Logs, vibeopstest.LogLine{Service: web, Time: "2023-11-14T22:13:22Z", Level: "info", Text: "later"})
	r = result(ok("READ_LOGS", map[string]any{"container": web, "cursor": out["cursor"]}))
	if l := list(r["lines"]); len(l) != 1 || field(l[0].(map[string]any), "text") != "[2023-11-14 22:13:22] later" {
		t.Fatalf("READ_LOGS cursor: %v", r)
	}
	fail("READ_LOGS", map[string]any{"cursor": "junk"}, "INVALID_ARGUMENT")
	fail("READ_LOGS", map[string]any{"level": "LOUD"}, "INVALID_ARGUMENT")

	// JOB_PROGRESS
	if r = result(ok("JOB_PROGRESS", map[string]any{"id": "a1"})); r["running"] != false {
		t.Fatalf("JOB_PROGRESS: %v", r)
	}

	// GET_TREE: measure, then upload what was measured
	m := result(ok("GET_TREE", map[string]any{"container": web, "path": "etc/app"}))
	if m["size"] == nil || m["size"].(float64) == 0 || !isSHA(m["sha256"].(string)) || m["skipped"] != float64(0) {
		t.Fatalf("GET_TREE measure: %v", m)
	}
	u := result(ok("GET_TREE", map[string]any{"container": web, "path": "etc/app", "sha256": m["sha256"], "size": m["size"], "put_url": "https://hub.test/put/tree"}))
	body := hub.uploaded["https://hub.test/put/tree"]
	if u["sha256"] != m["sha256"] || u["size"] != m["size"] || u["skipped"] != float64(0) || sum(body) != m["sha256"] {
		t.Fatalf("GET_TREE upload: %v", u)
	}
	names := map[string]bool{}
	for tr := tar.NewReader(bytes.NewReader(body)); ; {
		h, err := tr.Next()
		if err != nil {
			break
		}
		names[h.Name] = true
	}
	if !names["etc/app/web.conf"] || !names["etc/app/link"] {
		t.Fatalf("GET_TREE tar: %v", names)
	}
	fail("GET_TREE", map[string]any{"container": web, "path": "etc/app", "sha256": sum([]byte("other")), "size": 1, "put_url": "https://hub.test/put/tree2"}, "CHANGED_DURING_READ")
	fail("GET_TREE", map[string]any{"container": web, "path": "etc/app", "put_url": "https://hub.test/put/tree3"}, "INVALID_ARGUMENT")
	fail("GET_TREE", map[string]any{"container": web, "path": "etc/nope"}, "NOT_FOUND")
	fail("GET_TREE", map[string]any{"container": web, "path": "."}, "INVALID_PATH")

	// DEV_END keep_running leaves devmode on; discard turns it off
	out = ok("DEV_END", map[string]any{"mode": "keep_running"})
	r = result(out)
	if r["mode"] != "keep_running" || r["rebooting"] != false || r["on_device"] != "devmode/system" || r["base"] != "1.2" || out["cursor"] == nil || !d.Active {
		t.Fatalf("DEV_END keep_running: %v", out)
	}
	if e := srv.CallsOf("end"); e[len(e)-1].Str("mode") != "keep" {
		t.Fatalf("keep_running is vibe-ops' keep: %v", e)
	}
	out = ok("DEV_END", map[string]any{"mode": "discard"})
	r = result(out)
	if r["mode"] != "discard" || r["rebooting"] != false || r["base"] != "1.2" || r["revision"] != "1.2" || d.Active {
		t.Fatalf("DEV_END discard: %v", out)
	}
}

func TestUnreachableIsRetryable(t *testing.T) {
	c, s, _, _ := newTest(t)
	s.Stop()
	for _, cmd := range []string{"DEVMODE_STATUS", "LS"} {
		res, out := send(t, c, cmd, map[string]any{"container": "x", "path": "etc"})
		if res.Status != commands.StatusError || field(out, "error", "code") != "BUSY" || field(out, "error", "retryable") != true {
			t.Fatalf("%s: %s", cmd, res.Output)
		}
	}
	if _, err := c.DeviceMeta(context.Background()); err == nil {
		t.Fatal("device-meta without vibe-ops")
	}
	s.Start(t)
	if res, _ := send(t, c, "DEVMODE_STATUS", nil); res.Status != commands.StatusOK {
		t.Fatalf("after the restart: %s", res.Output)
	}
}

func TestContainerIsChecked(t *testing.T) {
	c, s, _, _ := newTest(t)
	for _, cmd := range []string{"LS", "EXEC", "APPLY_CHANGES", "CONTAINER_CTL"} {
		for _, a := range []string{`{}`, `{"container":"a/b"}`, `{"container":".."}`} {
			res := c.Do(context.Background(), commands.Request{ID: "1", Cmd: cmd, Args: json.RawMessage(a)})
			if res.Status != commands.StatusError || !strings.Contains(string(res.Output), "INVALID_ARGUMENT") {
				t.Fatalf("%s %s: %s", cmd, a, res.Output)
			}
		}
	}
	if len(s.Calls()) != 0 {
		t.Fatalf("a bad name reached vibe-ops: %v", s.Calls())
	}
	if res := c.Do(context.Background(), commands.Request{ID: "1", Cmd: "LS", Args: json.RawMessage(`[1]`)}); res.Status != commands.StatusError {
		t.Fatal("args are an object")
	}
}

func TestSubmitPublishesTheAnswer(t *testing.T) {
	c, _, _, _ := newTest(t)
	done := make(chan commands.Result, 1)
	c.Submit(context.Background(), commands.Request{ID: "7", Cmd: "JOB_PROGRESS"}, time.Minute, func(r commands.Result) { done <- r })
	if r := <-done; r.ID != "7" || r.Status != commands.StatusOK {
		t.Fatalf("%+v", r)
	}
}

func TestBusyAtTheLimit(t *testing.T) {
	c, s, _, _ := newTest(t)
	block := make(chan struct{})
	s.Handle("describe", func(vibeopstest.Args) (any, *vibeops.Error) { <-block; return map[string]any{}, nil })
	var wg sync.WaitGroup
	for i := 0; i < maxRunning; i++ {
		wg.Add(1)
		go func() { defer wg.Done(); send(t, c, "DEVMODE_STATUS", nil) }()
	}
	for len(s.CallsOf("describe")) < maxRunning {
		time.Sleep(time.Millisecond)
	}
	res, out := send(t, c, "DEVMODE_STATUS", nil)
	close(block)
	wg.Wait()
	if res.Status != commands.StatusError || field(out, "error", "code") != "BUSY" {
		t.Fatalf("busy: %s", res.Output)
	}
}

func TestDeviceMeta(t *testing.T) {
	c, _, d, _ := newTest(t)
	d.Services = map[string]string{"b.service": "started", "a.service": "stopped", "c.service": "unknown"}
	meta, err := c.DeviceMeta(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if meta["pantavisor.devmode.allowed"] != "1" || meta["pantavisor.revision"] != "1.2" || meta["pantavisor.devmode"] != nil {
		t.Fatalf("meta %v", meta)
	}
	if got, _ := json.Marshal(meta["pantavisor.sdk.os"]); string(got) != `{"id":"poky","init":"systemd","libc":"glibc","pretty_name":"Poky 1.2","version_id":"1.2"}` {
		t.Fatalf("os: %s", got)
	}
	if got, _ := json.Marshal(meta["pantavisor.sdk.services"]); string(got) != `{"count":3,"list":[{"name":"b.service","state":"STARTED"}]}` {
		t.Fatalf("services: %s", got)
	}
	if got, _ := json.Marshal(meta["pantavisor.sdk.devmode.folders"]); string(got) != `["/etc","/usr"]` {
		t.Fatalf("folders: %s", got)
	}
	d.Active = true
	if meta, _ = c.DeviceMeta(context.Background()); meta["pantavisor.devmode"] != "devmode/system" {
		t.Fatalf("in a session: %v", meta)
	}
}

func TestDeviceMetaFromDescribe(t *testing.T) {
	c, _, d, _ := newTest(t)
	d.Services = map[string]string{"a.service": "failed", "b.service": "started", "c.service": "stopped"}
	d.Total = 90
	d.Platform = map[string]any{"id": "poky", "version_id": "", "build_id": "20261124", "pretty_name": "Poky", "init": "systemd"}
	meta, err := c.DeviceMeta(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if meta["pantavisor.revision"] != "20261124" {
		t.Fatalf("BUILD_ID is the revision without VERSION_ID: %v", meta["pantavisor.revision"])
	}
	if got, _ := json.Marshal(meta["pantavisor.sdk.services"]); string(got) != `{"count":90,"list":[{"name":"a.service","state":"ERROR"},{"name":"b.service","state":"STARTED"}]}` {
		t.Fatalf("services: %s", got)
	}
	// with the services limited by the config all of them are listed
	d.Allowlist = true
	meta, _ = c.DeviceMeta(context.Background())
	if got, _ := json.Marshal(meta["pantavisor.sdk.services"]); !strings.Contains(string(got), "c.service") || !strings.Contains(string(got), `"count":90`) {
		t.Fatalf("allowlist: %s", got)
	}
	d.Platform = map[string]any{}
	if meta, _ = c.DeviceMeta(context.Background()); meta["pantavisor.revision"] != "0" {
		t.Fatalf("revision %v", meta["pantavisor.revision"])
	}
}

func TestDevmodeOffIsNotAllowed(t *testing.T) {
	c, _, d, _ := newTest(t)
	d.Disabled = true
	for cmd, a := range map[string]any{
		"DEV_BEGIN":     map[string]any{},
		"APPLY_CHANGES": map[string]any{"container": "w", "ops": []map[string]any{{"op": "mkdir", "path": "etc/a"}}},
	} {
		res, out := send(t, c, cmd, a)
		if res.Status != commands.StatusError || field(out, "error", "code") != "DEV_MODE_NOT_ALLOWED" {
			t.Fatalf("%s: %s", cmd, res.Output)
		}
	}
	// the answer of a write vibe-ops refuses is mapped too
	if e := fromOps(&vibeops.Error{Code: vibeops.CodeNotAllowed, Message: "off"}); e.Code != CodeNotAllowed {
		t.Fatalf("%v", e)
	}
	meta, err := c.DeviceMeta(context.Background())
	if err != nil || meta["pantavisor.devmode.allowed"] != "0" {
		t.Fatalf("meta %v %v", meta, err)
	}
}

func TestDeviceMetaHasNoSDKOrInstructions(t *testing.T) {
	c, _, d, _ := newTest(t)
	text := "# Notes\n"
	d.Instructions = &text
	d.SDK = map[string]any{"name": "poky-glibc"}
	meta, _ := c.DeviceMeta(context.Background())
	for _, k := range []string{"pantavisor.sdk.sdk", "pantavisor.sdk.instructions", "pantavisor.sdk.instructions.truncated"} {
		if _, ok := meta[k]; ok {
			t.Fatalf("%s is answered by DESCRIBE, not published: %v", k, meta)
		}
	}
}

func TestDescribe(t *testing.T) {
	c, _, d, _ := newTest(t)
	d.Disabled = true // reading needs neither devmode nor the lease
	_, out := send(t, c, "DESCRIBE", map[string]any{"ignored": 1})
	r := result(out)
	if r["sdk"] != nil || r["instructions"] != nil || r["instructions_truncated"] != false {
		t.Fatalf("nothing on the device: %v", r)
	}

	text := "# Notes\nUse the SDK.\n"
	d.Instructions = &text
	d.SDK = map[string]any{"name": "poky-glibc", "version": "5.0"}
	res, out := send(t, c, "DESCRIBE", nil)
	if res.Status != commands.StatusOK {
		t.Fatalf("%s", res.Output)
	}
	r = result(out)
	if r["instructions"] != text || r["instructions_truncated"] != false || field(r, "sdk", "kind") != "image" || field(r, "sdk", "name") != "poky-glibc" {
		t.Fatalf("describe: %v", r)
	}

	// longer than 32 KiB: cut at a character, flagged
	long := strings.Repeat("a", maxInstructions-1) + "é" + "tail"
	d.Instructions = &long
	_, out = send(t, c, "DESCRIBE", nil)
	r = result(out)
	got, _ := r["instructions"].(string)
	if len(got) != maxInstructions-1 || !utf8.ValidString(got) || r["instructions_truncated"] != true {
		t.Fatalf("long text: len %d valid %v flag %v", len(got), utf8.ValidString(got), r["instructions_truncated"])
	}

	// vibe-ops already cut it at 64 KiB
	d.Instructions = &text
	d.InstructionsTruncated = true
	_, out = send(t, c, "DESCRIBE", nil)
	if r = result(out); r["instructions_truncated"] != true {
		t.Fatalf("flag from vibe-ops: %v", r)
	}
}
