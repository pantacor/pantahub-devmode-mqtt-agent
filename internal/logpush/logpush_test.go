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

package logpush

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/pantacor/pantahub-devmode-mqtt-agent/internal/hub"
	"github.com/pantacor/pantahub-devmode-mqtt-agent/internal/state"
	"github.com/pantacor/pantahub-devmode-mqtt-agent/internal/wire"
)

// fakeLogs hands out lines after the cursor it is given, cursors "1", "2", ...
type fakeLogs struct {
	init   string
	lines  []wire.LogLine
	err    *wire.Error
	afters []string
}

func (f *fakeLogs) Init(context.Context) string {
	if f.init == "" {
		return "systemd"
	}
	return f.init
}

func (f *fakeLogs) ReadLog(_ context.Context, service, after string, tail int) (wire.LogRead, *wire.Error) {
	f.afters = append(f.afters, after)
	if f.err != nil {
		return wire.LogRead{}, f.err
	}
	start := 0
	if after == "" {
		start = max(len(f.lines)-tail, 0)
	} else {
		_, _ = fmt.Sscan(after, &start)
	}
	r := wire.LogRead{Cursor: fmt.Sprint(len(f.lines))}
	for i := start; i < len(f.lines); i++ {
		l := f.lines[i]
		l.Cursor = fmt.Sprint(i + 1)
		r.Lines = append(r.Lines, l)
	}
	return r, nil
}

func (f *fakeLogs) add(msg string) {
	f.lines = append(f.lines, wire.LogLine{Service: "web.service", PID: 7, Time: "2023-11-14T22:13:20.123456Z", Level: "info", Text: msg + "\n"})
}

// fakeHub keeps what was posted; answer decides each POST's result.
type fakeHub struct {
	posts  [][]Entry
	logins int
	answer func(batch []Entry) error
}

func (h *fakeHub) PostLogs(_ context.Context, body []byte) error {
	var batch []Entry
	if err := json.Unmarshal(body, &batch); err != nil {
		return err
	}
	if h.answer != nil {
		if err := h.answer(batch); err != nil {
			return err
		}
	}
	h.posts = append(h.posts, batch)
	return nil
}

func (h *fakeHub) Login() error { h.logins++; return nil }

func pusher(t *testing.T, l *fakeLogs, h *fakeHub) (*Pusher, *[]string) {
	t.Helper()
	var logged []string
	return &Pusher{Logs: l, Hub: h, Dir: state.Dir(t.TempDir()), Self: []string{"pantahub-devmode-agent.service"},
		Logf: func(f string, a ...any) { logged = append(logged, fmt.Sprintf(f, a...)) }}, &logged
}

func httpErr(code int) error {
	// the client's errors for a status, as the Hub client returns them
	return &hub.HTTPError{Code: code}
}

func TestEntriesHaveThePantavisorShape(t *testing.T) {
	l, h := &fakeLogs{}, &fakeHub{}
	l.add("connected")
	l.lines = append(l.lines, wire.LogLine{Service: "pantahub-devmode-agent.service", Time: "2023-11-14T22:13:21Z", Level: "err", Text: "boom"})
	l.lines = append(l.lines, wire.LogLine{Time: "2023-11-14T22:13:22Z", Level: "warning", Text: "kernel"})
	p, _ := pusher(t, l, h)
	if sent, err := p.Once(context.Background()); !sent || err != nil {
		t.Fatalf("once %v %v", sent, err)
	}
	if len(h.posts) != 1 || len(h.posts[0]) != 3 {
		t.Fatalf("posts %+v", h.posts)
	}
	a, b, c := h.posts[0][0], h.posts[0][1], h.posts[0][2]
	if a.Plat != "web.service" || a.Src != "/journal" || a.Msg != "connected" || a.Level != "INFO" || a.Rev != "0" || a.TSec != 1700000000 || a.TNano != 123456000 {
		t.Fatalf("entry %+v", a)
	}
	if b.Level != "ERROR" || b.Plat != "pantavisor" || b.Src != "/pantavisor.log" {
		t.Fatalf("the connector's own line %+v", b)
	}
	if c.Level != "WARN" || c.Plat != "syslog" || c.Src != "/journal" {
		t.Fatalf("a line without a service %+v", c)
	}
	self := []string{"pantahub-devmode-agent.service", "pantahub-devmode-agent"}
	for _, tc := range []struct{ init, service, plat, src string }{
		{"initd", "crond", "crond", "/syslog"}, {"initd", "", "syslog", "/syslog"}, {"initd", "pantahub-devmode-agent", "pantavisor", "/pantavisor.log"},
		{"systemd", "sshd.service", "sshd.service", "/journal"},
	} {
		if p, src := Source(tc.init, self, tc.service); p != tc.plat || src != tc.src {
			t.Fatalf("%+v: %s %s", tc, p, src)
		}
	}
}

func TestCursorIsKeptAcrossRestarts(t *testing.T) {
	l, h := &fakeLogs{}, &fakeHub{}
	l.add("one")
	p, _ := pusher(t, l, h)
	_, _ = p.Once(context.Background())
	l.add("two")
	again := &Pusher{Logs: l, Hub: h, Dir: p.Dir, Logf: p.Logf}
	_, _ = again.Once(context.Background())
	if len(h.posts) != 2 || h.posts[1][0].Msg != "two" || l.afters[1] != "1" {
		t.Fatalf("posts %+v afters %v", h.posts, l.afters)
	}
	// a cursor of another service manager is not used
	l.init = "initd"
	other := &Pusher{Logs: l, Hub: h, Dir: p.Dir, Logf: p.Logf}
	_, _ = other.Once(context.Background())
	if l.afters[2] != "" {
		t.Fatalf("afters %v", l.afters)
	}
}

func TestBatchesStayWithinPantavisorLimits(t *testing.T) {
	l, h := &fakeLogs{}, &fakeHub{}
	for i := 0; i < 450; i++ {
		l.add("line")
	}
	p, _ := pusher(t, l, h)
	_, _ = p.Once(context.Background())
	if len(h.posts) != 3 || len(h.posts[0]) != MaxBatchEntries || len(h.posts[2]) != 50 {
		t.Fatalf("batches %d", len(h.posts))
	}
	big := strings.Repeat("x", 8000)
	l2, h2 := &fakeLogs{}, &fakeHub{}
	for i := 0; i < 40; i++ {
		l2.add(big)
	}
	p2, _ := pusher(t, l2, h2)
	_, _ = p2.Once(context.Background())
	for _, b := range h2.posts {
		body, _ := json.Marshal(b)
		if len(body) > MaxBatchBytes {
			t.Fatalf("batch of %d bytes", len(body))
		}
	}
	if len(h2.posts) < 2 {
		t.Fatalf("one batch of 320 KB")
	}
}

func TestRefusedLineIsDroppedAndTheRestSent(t *testing.T) {
	l := &fakeLogs{}
	for _, m := range []string{"a", "poison", "c"} {
		l.add(m)
	}
	h := &fakeHub{answer: func(b []Entry) error {
		for _, e := range b {
			if e.Msg == "poison" {
				return httpErr(400)
			}
		}
		return nil
	}}
	p, logged := pusher(t, l, h)
	sent, err := p.Once(context.Background())
	if !sent || err != nil {
		t.Fatalf("once %v %v", sent, err)
	}
	var got []string
	for _, b := range h.posts {
		for _, e := range b {
			got = append(got, e.Msg)
		}
	}
	if strings.Join(got, ",") != "a,c" || len(*logged) != 1 || p.loadCursor("systemd") != "3" {
		t.Fatalf("sent %v logged %v cursor %q", got, *logged, p.loadCursor("systemd"))
	}
}

func TestTransientErrorsKeepTheCursorAndBackOff(t *testing.T) {
	for _, err := range []error{httpErr(500), httpErr(429), httpErr(403), errors.New("connection refused")} {
		l, h := &fakeLogs{}, &fakeHub{answer: func([]Entry) error { return err }}
		l.add("one")
		p, logged := pusher(t, l, h)
		for i := 0; i < 3; i++ {
			if _, e := p.Once(context.Background()); e == nil {
				t.Fatalf("%v: no error", err)
			}
		}
		if p.loadCursor("systemd") != "" || len(*logged) != 1 || p.failWait() != 8*time.Second {
			t.Fatalf("%v: cursor %q logged %v wait %s", err, p.loadCursor("systemd"), *logged, p.failWait())
		}
		h.answer = nil
		_, _ = p.Once(context.Background())
		if p.loadCursor("systemd") != "1" || p.failures != 0 || !strings.Contains((*logged)[1], "works again") {
			t.Fatalf("%v: after recovery %q %v", err, p.loadCursor("systemd"), *logged)
		}
	}
	p := &Pusher{failures: 40}
	if p.failWait() != failMax {
		t.Fatal("the wait is capped")
	}
}

func TestExpiredTokenLogsInAgain(t *testing.T) {
	l := &fakeLogs{}
	l.add("one")
	first := true
	h := &fakeHub{}
	h.answer = func([]Entry) error {
		if first {
			first = false
			return fmt.Errorf("post: %w", hub.ErrUnauthorized)
		}
		return nil
	}
	p, _ := pusher(t, l, h)
	if sent, err := p.Once(context.Background()); !sent || err != nil || h.logins != 1 {
		t.Fatalf("once %v %v logins %d", sent, err, h.logins)
	}
}

func TestLostCursorStartsOver(t *testing.T) {
	l, h := &fakeLogs{}, &fakeHub{}
	l.add("one")
	p, _ := pusher(t, l, h)
	p.saveCursor("systemd", "gone")
	// vibe-ops not running is not a lost cursor
	l.err = &wire.Error{Code: wire.CodeBusy, Message: "vibe-ops is not running"}
	for i := 0; i < badReads; i++ {
		_, _ = p.Once(context.Background())
	}
	if p.loadCursor("systemd") != "gone" {
		t.Fatalf("cursor %q", p.loadCursor("systemd"))
	}
	l.err = &wire.Error{Code: wire.CodeInternal, Message: "journalctl failed"}
	for i := 0; i < badReads; i++ {
		_, _ = p.Once(context.Background())
	}
	if p.loadCursor("systemd") != "" {
		t.Fatalf("cursor %q", p.loadCursor("systemd"))
	}
}

func TestRunStopsWithItsContext(t *testing.T) {
	l, h := &fakeLogs{}, &fakeHub{}
	p, _ := pusher(t, l, h)
	ctx, cancel := context.WithCancel(context.Background())
	var waits []time.Duration
	p.Sleep = func(_ context.Context, d time.Duration) {
		waits = append(waits, d)
		if len(waits) == 12 {
			cancel()
		}
	}
	p.Run(ctx)
	// nothing new: the wait grows a second at a time up to idleMax
	if waits[0] != time.Second || waits[11] != idleMax {
		t.Fatalf("waits %v", waits)
	}
}

func TestCursorIsSavedAfterEachBatch(t *testing.T) {
	l := &fakeLogs{}
	for i := 0; i < 450; i++ {
		l.add("line")
	}
	posts := 0
	h := &fakeHub{answer: func([]Entry) error {
		if posts++; posts == 2 {
			return httpErr(500)
		}
		return nil
	}}
	p, _ := pusher(t, l, h)
	if _, err := p.Once(context.Background()); err == nil {
		t.Fatal("the second batch should fail")
	}
	// a restart after the crash goes on after the batch that went out
	if c := p.loadCursor("systemd"); c != fmt.Sprint(MaxBatchEntries) {
		t.Fatalf("cursor %q", c)
	}
	again := &Pusher{Logs: l, Hub: h, Dir: p.Dir, Logf: p.Logf}
	_, _ = again.Once(context.Background())
	if n := len(h.posts[0]) + len(h.posts[1]) + len(h.posts[2]); n != 450 {
		t.Fatalf("%d lines reached the Hub", n)
	}
}
