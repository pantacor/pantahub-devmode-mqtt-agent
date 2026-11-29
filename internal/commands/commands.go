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

// Package commands holds the command request and result the Hub and the agent
// exchange over MQTT, the expiry check and the record of commands already run.
package commands

import (
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"
)

// Request is a command as the Hub sends it on ph/v1/dev/<id>/commands.
type Request struct {
	ID        string          `json:"id"`
	Cmd       string          `json:"cmd"`
	Args      json.RawMessage `json:"args,omitempty"`
	ExpiresAt time.Time       `json:"expires_at"`
}

// Result is the answer published on ph/v1/dev/<id>/commands/result.
type Result struct {
	ID     string          `json:"id"`
	Cmd    string          `json:"cmd"`
	Status string          `json:"status"`
	Code   int             `json:"code"`
	Output json.RawMessage `json:"output"`
	Error  string          `json:"error"`
}

// Result statuses.
const (
	StatusOK       = "ok"
	StatusError    = "error"
	StatusRejected = "rejected"
)

// MaxOutput caps the output carried in a result; the broker's packet limit is
// 512 KiB and a result must never be the message that breaks the session.
const MaxOutput = 256 * 1024

// Parse decodes a request. A request that cannot even name itself (no id)
// cannot be answered and returns an error; everything else is validated by
// Run so it gets a rejected result.
func Parse(payload []byte) (Request, error) {
	var req Request
	if err := json.Unmarshal(payload, &req); err != nil {
		return req, fmt.Errorf("malformed command: %w", err)
	}
	if req.ID == "" {
		return req, errors.New("command without id")
	}
	if !validID(req.ID) {
		return req, errors.New("command with a malformed id")
	}
	return req, nil
}

// MaxIDLen bounds a command id. The Hub's are 24-character ObjectIDs.
const MaxIDLen = 128

// validID accepts printable ASCII without spaces: an id is echoed in the
// result and persisted one per line (see Seen).
func validID(id string) bool {
	if len(id) > MaxIDLen {
		return false
	}
	for i := 0; i < len(id); i++ {
		if id[i] <= ' ' || id[i] > '~' {
			return false
		}
	}
	return true
}

// EarliestTime is before any time this agent can really be running at. A
// clock earlier than it was never set: a board without an RTC boots at 1970,
// or at its image's build date, until NTP catches up.
var EarliestTime = time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)

// MaxTTL is the longest an ordinary command may still have to live. One that
// seems to have longer says the clock it is judged by is behind, and would
// otherwise let a stale command through.
const MaxTTL = 10 * time.Minute

// MaxTransferTTL is the longest an upload command may still have to live: the
// Hub sizes its expiry by the size to upload, up to 23 hours.
const MaxTransferTTL = 24 * time.Hour

// ReasonClockUnset is the reason given for commands refused because the time
// they are judged by cannot be trusted.
const ReasonClockUnset = "device clock not synchronised, cannot check the command's expiry"

// uploads names the commands that may carry a put_url to upload to.
var uploads = map[string]bool{"GET_TREE": true, "PUT_FILE": true}

// isUpload reports whether req uploads to a signed URL (it carries a put_url).
func isUpload(req Request) bool {
	if !uploads[req.Cmd] {
		return false
	}
	var a struct {
		PutURL string `json:"put_url"`
	}
	return json.Unmarshal(req.Args, &a) == nil && a.PutURL != ""
}

// Rejected builds the result for a request that is refused.
func Rejected(req Request, why string) Result {
	return Result{ID: req.ID, Cmd: req.Cmd, Status: StatusRejected, Output: json.RawMessage("null"), Error: why}
}

// Check says why a request cannot run now: no expiry, a clock that was
// never set, or an expired command. "" means it may run.
func Check(req Request, now time.Time) string {
	// A persistent MQTT session can hand over a command queued long ago; a
	// stale REBOOT_DEVICE must never run. No expiry at all is refused too.
	// now should be the Hub's time (the caller knows it from REST answers);
	// a clock that was plainly never set cannot tell stale from fresh, so
	// nothing is run on its word.
	maxTTL := MaxTTL
	if isUpload(req) {
		maxTTL = MaxTransferTTL
	}
	switch {
	case req.ExpiresAt.IsZero():
		return "command has no expiry"
	case now.Before(EarliestTime):
		return ReasonClockUnset
	case req.ExpiresAt.Sub(now) > maxTTL:
		return fmt.Sprintf("command expiry is too far ahead (%s); the device clock may be behind", req.ExpiresAt.Sub(now).Round(time.Second))
	case now.After(req.ExpiresAt):
		return "command expired"
	}
	return ""
}

// Seen remembers the ids already executed, so a QoS 1 redelivery or a
// session replay cannot run a command twice. An id is kept until its command
// has expired, which is as long as a redelivery can still be run; max is only
// a safety bound, past which the oldest go first.
// The caller persists IDs, so a command that rebooted the device is not run
// again when the broker redelivers it after the reboot.
type Seen struct {
	ids   map[string]time.Time // zero: no expiry known
	order []string
	max   int
}

// SeenMargin is how long past its expiry an id is still remembered, for a
// Hub clock that differs from the device's.
const SeenMargin = 2 * time.Minute

// NewSeen returns a set holding at most max ids, seeded with lines (oldest
// first), as IDs returned them. Expired lines and junk are dropped.
func NewSeen(max int, lines ...string) *Seen {
	s := &Seen{ids: map[string]time.Time{}, max: max}
	now := time.Now()
	for _, line := range lines {
		id, until, ok := strings.Cut(line, " ")
		var exp time.Time
		if ok {
			sec, err := strconv.ParseInt(until, 10, 64)
			if err != nil {
				continue
			}
			exp = time.Unix(sec, 0)
		}
		if id != "" && validID(id) {
			s.AddUntil(id, exp, now)
		}
	}
	s.prune(now)
	return s
}

// IDs returns what to persist, oldest first: "id", or "id <unix expiry>"
// when the command's expiry is known.
func (s *Seen) IDs() []string {
	out := make([]string, 0, len(s.order))
	for _, id := range s.order {
		if exp := s.ids[id]; !exp.IsZero() {
			out = append(out, id+" "+strconv.FormatInt(exp.Unix(), 10))
		} else {
			out = append(out, id)
		}
	}
	return out
}

// AddUntil records id, remembered until expires (plus SeenMargin), and
// reports whether it was new. Ids whose time is over at now are forgotten.
func (s *Seen) AddUntil(id string, expires, now time.Time) bool {
	if !now.IsZero() {
		s.prune(now)
	}
	if _, ok := s.ids[id]; ok {
		return false
	}
	s.ids[id] = expires
	s.order = append(s.order, id)
	if len(s.order) > s.max {
		delete(s.ids, s.order[0])
		s.order = s.order[1:]
	}
	return true
}

func (s *Seen) prune(now time.Time) {
	kept := s.order[:0]
	for _, id := range s.order {
		if exp := s.ids[id]; !exp.IsZero() && now.After(exp.Add(SeenMargin)) {
			delete(s.ids, id)
			continue
		}
		kept = append(kept, id)
	}
	s.order = kept
}
