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

// Package logpush uploads the device's log, read through vibe-ops, to the
// Hub's /logs/ endpoint, the way Pantavisor's logger does: JSON arrays of
// entries, at most 200 entries and 256 KiB a request, a batch the Hub
// refuses narrowed down to the line it refuses, which is dropped, and a
// cursor saved after each batch, so a restart goes on from there.
package logpush

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"strings"
	"time"

	"github.com/pantacor/pantahub-devmode-mqtt-agent/internal/hub"
	"github.com/pantacor/pantahub-devmode-mqtt-agent/internal/state"
	"github.com/pantacor/pantahub-devmode-mqtt-agent/internal/wire"
)

// Limits of one POST, as Pantavisor's logger has them.
const (
	MaxBatchBytes   = 256 * 1024
	MaxBatchEntries = 200
)

const (
	// CursorFile keeps the place in the logs up to which the Hub has them.
	CursorFile = "logs-cursor"
	// Revision is the Hub revision logs are filed under: a plain image runs
	// its factory revision, the only one its trail has.
	Revision = "0"
	// firstTail is how much of the logs a device with no cursor yet sends.
	firstTail = 500
	// idleMax is the longest wait between reads when there is nothing new;
	// the wait grows by a second each time, as Pantavisor's does.
	idleMax = 10 * time.Second
	// failBase and failMax bound the wait after failed uploads.
	failBase = 2 * time.Second
	failMax  = 5 * time.Minute
	// warnEvery is how often failures are logged while they go on.
	warnEvery = 10 * time.Minute
	// badReads is how many failed reads from a cursor in a row make the
	// pusher start over from the end of the logs: the cursor is gone.
	badReads = 3
)

// Entry is one log entry as the Hub reads it.
type Entry struct {
	TSec  int64  `json:"tsec,omitempty"`
	TNano int64  `json:"tnano,omitempty"`
	Level string `json:"lvl"`
	Src   string `json:"src"`
	Plat  string `json:"plat"`
	Rev   string `json:"rev"`
	Msg   string `json:"msg"`
}

// Hub is what the pusher needs of the Hub client.
type Hub interface {
	PostLogs(ctx context.Context, entries []byte) error
	Login() error
}

// Logs is what the pusher reads: vibe-ops' logs of every service, and
// the service manager, which names them.
type Logs interface {
	ReadLog(ctx context.Context, service, after string, tail int) (wire.LogRead, *wire.Error)
	Init(ctx context.Context) string
}

// Pusher reads the logs and posts them.
type Pusher struct {
	Logs Logs
	Hub  Hub
	Dir  state.Dir
	// Self names the connector's own service; its lines are the device log.
	Self []string
	Logf func(string, ...any)
	// Sleep waits d or until ctx ends; tests replace it.
	Sleep func(ctx context.Context, d time.Duration)

	failures  int
	failSince time.Time
	lastWarn  time.Time
	badReads  int
	// pending is what was read and is not on the Hub yet, and places the
	// cursor after each of its lines.
	pending []Entry
	places  []string
}

type savedCursor struct {
	Manager string `json:"manager"`
	Cursor  string `json:"cursor"`
}

// loadCursor is the saved place, "" when there is none or it was saved for
// another service manager.
func (p *Pusher) loadCursor(init string) string {
	var c savedCursor
	if b := p.Dir.Read(CursorFile); b == nil || json.Unmarshal(b, &c) != nil || c.Manager != init {
		return ""
	}
	return c.Cursor
}

func (p *Pusher) saveCursor(init, c string) {
	b, _ := json.Marshal(savedCursor{Manager: init, Cursor: c})
	if err := p.Dir.WriteAtomic(CursorFile, b); err != nil {
		p.Logf("logs: cannot save the upload cursor: %v", err)
	}
}

// Source is the plat and src a line is filed under: the unit (or program)
// that wrote it is the plat and the journal or syslog is the src, as before
// vibe-ops. The connector's own lines are Pantavisor's device log.
func Source(init string, self []string, service string) (plat, src string) {
	if slices.Contains(self, service) {
		return "pantavisor", "/pantavisor.log"
	}
	if service == "" {
		service = "syslog"
	}
	if init == "systemd" {
		return service, "/journal"
	}
	return service, "/syslog"
}

// entry turns a line into the Hub's.
func (p *Pusher) entry(init string, l wire.LogLine) Entry {
	plat, src := Source(init, p.Self, l.Service)
	out := Entry{Level: wire.Level(l.Level), Src: src, Plat: plat, Rev: Revision, Msg: wire.ClipLine(strings.TrimRight(l.Text, "\r\n"))}
	if t := l.When(); !t.IsZero() {
		out.TSec, out.TNano = t.Unix(), int64(t.Nanosecond())
	}
	return out
}

// Run uploads until ctx ends.
func (p *Pusher) Run(ctx context.Context) {
	if p.Sleep == nil {
		p.Sleep = sleep
	}
	idle := time.Duration(0)
	for ctx.Err() == nil {
		sent, err := p.Once(ctx)
		switch {
		case ctx.Err() != nil:
			return
		case err != nil:
			p.Sleep(ctx, p.failWait())
		case sent:
			idle = max(idle-time.Second, 0)
			p.Sleep(ctx, idle)
		default:
			idle = min(idle+time.Second, idleMax)
			p.Sleep(ctx, idle)
		}
	}
}

func sleep(ctx context.Context, d time.Duration) {
	if d <= 0 {
		return
	}
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
	case <-t.C:
	}
}

// failWait is the wait after the failures so far, doubling up to failMax.
func (p *Pusher) failWait() time.Duration {
	return min(failBase<<min(max(p.failures-1, 0), 10), failMax)
}

// failed counts a failure and logs the first one, then a summary every
// warnEvery: an unreachable Hub fails every upload.
func (p *Pusher) failed(what string, err error) {
	now := time.Now()
	if p.failures == 0 {
		p.failSince = now
	}
	p.failures++
	if p.failures == 1 || now.Sub(p.lastWarn) >= warnEvery {
		p.Logf("logs: %s (%d failures since %s): %v", what, p.failures, p.failSince.Format(time.RFC3339), err)
		p.lastWarn = now
	}
}

func (p *Pusher) ok() {
	if p.failures > 0 {
		p.Logf("logs: upload to the Hub works again after %d failures", p.failures)
	}
	p.failures = 0
}

// Once reads what is new and posts it. sent says something went to the Hub;
// an error means the rest waits for the next try.
func (p *Pusher) Once(ctx context.Context) (sent bool, err error) {
	init := p.Logs.Init(ctx)
	if len(p.pending) == 0 {
		cursor := p.loadCursor(init)
		r, e := p.Logs.ReadLog(ctx, "", cursor, firstTail)
		if e != nil {
			// a vibe-ops that is not running says nothing about the cursor
			if e.Code != wire.CodeBusy {
				p.badReads++
			}
			if cursor != "" && p.badReads >= badReads {
				p.Logf("logs: cannot read on from the saved place (%v); starting from the newest lines", e)
				p.saveCursor(init, "")
				p.badReads = 0
			}
			p.failed("cannot read the logs", e)
			return false, e
		}
		p.badReads = 0
		if len(r.Lines) == 0 {
			if r.Cursor != "" && r.Cursor != cursor {
				p.saveCursor(init, r.Cursor)
			}
			return false, nil
		}
		// each line carries the place after it; one without it keeps the place before
		place := cursor
		for i, l := range r.Lines {
			switch {
			case l.Cursor != "":
				place = l.Cursor
			case i == len(r.Lines)-1 && r.Cursor != "":
				place = r.Cursor
			}
			p.pending = append(p.pending, p.entry(init, l))
			p.places = append(p.places, place)
		}
	}
	isolate := false
	for len(p.pending) > 0 {
		end := batchEnd(p.pending, 0, isolate)
		body, _ := json.Marshal(p.pending[:end])
		err := p.post(ctx, body)
		switch {
		case err == nil:
			p.ok()
			p.saveCursor(init, p.places[end-1])
			sent, isolate, p.pending, p.places = true, false, p.pending[end:], p.places[end:]
		case rejected(err) && end > 1:
			// narrow the batch down to the line the Hub refuses
			isolate = true
		case rejected(err):
			p.Logf("logs: the Hub refuses a log line, dropped: %v: %.256s", err, body)
			p.saveCursor(init, p.places[end-1])
			isolate, p.pending, p.places = false, p.pending[end:], p.places[end:]
		default:
			p.failed("upload to the Hub failed", err)
			return sent, err
		}
	}
	p.pending, p.places = nil, nil
	return sent, nil
}

// post sends one batch, logging in again first when the token ran out.
func (p *Pusher) post(ctx context.Context, body []byte) error {
	err := p.Hub.PostLogs(ctx, body)
	if errors.Is(err, hub.ErrUnauthorized) {
		if lerr := p.Hub.Login(); lerr != nil {
			return err
		}
		err = p.Hub.PostLogs(ctx, body)
	}
	return err
}

// rejected says the Hub will never take the batch: a client error other
// than auth, a timeout or too many requests, which Pantavisor retries too.
func rejected(err error) bool {
	var he *hub.HTTPError
	if !errors.As(err, &he) {
		return false
	}
	switch he.Code {
	case 401, 403, 408, 429:
		return false
	}
	return he.Code >= 400 && he.Code < 500
}

// batchEnd is the end of the batch starting at start: within the limits, at
// least one entry, exactly one when isolating.
func batchEnd(entries []Entry, start int, isolate bool) int {
	size := 2 // the brackets
	end := start
	for end < len(entries) {
		b, _ := json.Marshal(entries[end])
		n := len(b) + 1
		if end > start && (end-start >= MaxBatchEntries || size+n > MaxBatchBytes) {
			break
		}
		size += n
		end++
		if isolate {
			break
		}
	}
	return end
}
