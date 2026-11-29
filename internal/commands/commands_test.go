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

package commands

import (
	"encoding/json"
	"strings"
	"testing"
	"time"
)

func TestParse(t *testing.T) {
	req, err := Parse([]byte(`{"id":"abc","cmd":"LS","args":{"path":"."},"expires_at":"2026-11-23T10:00:00Z"}`))
	if err != nil || req.ID != "abc" || req.Cmd != "LS" || !json.Valid(req.Args) {
		t.Fatalf("%+v %v", req, err)
	}
	for _, bad := range []string{`{`, `{"cmd":"LS"}`, `{"id":"a b"}`, `{"id":"` + strings.Repeat("x", MaxIDLen+1) + `"}`} {
		if _, err := Parse([]byte(bad)); err == nil {
			t.Fatalf("%q must be refused", bad)
		}
	}
}

func TestCheck(t *testing.T) {
	now := time.Date(2026, 11, 23, 10, 0, 0, 0, time.UTC)
	cases := map[string]struct {
		expires, now time.Time
		want         string
	}{
		"fresh":         {now.Add(time.Minute), now, ""},
		"expired":       {now.Add(-time.Second), now, "command expired"},
		"no expiry":     {time.Time{}, now, "command has no expiry"},
		"clock not set": {time.Unix(60, 0), time.Unix(0, 0), ReasonClockUnset},
	}
	for name, c := range cases {
		if got := Check(Request{ExpiresAt: c.expires}, c.now); got != c.want {
			t.Errorf("%s: %q, want %q", name, got, c.want)
		}
	}
}

func TestExpiryLimit(t *testing.T) {
	now := time.Date(2026, 11, 23, 10, 0, 0, 0, time.UTC)
	put := `{"container":"app","sha256":"x","put_url":"https://hub/put"}`
	cases := []struct {
		name    string
		cmd     string
		args    string
		ttl     time.Duration
		refused bool
	}{
		{"ordinary at 10 minutes", "RUN_GC", "", 10 * time.Minute, false},
		{"ordinary at 11 minutes", "RUN_GC", "", 11 * time.Minute, true},
		{"upload at 11 minutes", "GET_TREE", put, 11 * time.Minute, false},
		{"put file at 11 minutes", "PUT_FILE", put, 11 * time.Minute, false},
		{"upload at 23 hours", "GET_TREE", put, 23 * time.Hour, false},
		{"upload at 25 hours", "GET_TREE", put, 25 * time.Hour, true},
		{"get file with put_url at 11 minutes", "GET_FILE", put, 11 * time.Minute, true},
		{"get tree without put_url at 11 minutes", "GET_TREE", `{"container":"app"}`, 11 * time.Minute, true},
		{"put file without put_url at 11 minutes", "PUT_FILE", `{"container":"app"}`, 11 * time.Minute, true},
		{"put_url on another command at 11 minutes", "RUN_GC", put, 11 * time.Minute, true},
	}
	for _, c := range cases {
		r := Request{ID: "a", Cmd: c.cmd, ExpiresAt: now.Add(c.ttl)}
		if c.args != "" {
			r.Args = json.RawMessage(c.args)
		}
		why := Check(r, now)
		if c.refused != (why != "") {
			t.Fatalf("%s: %q", c.name, why)
		}
		if c.refused && (why == ReasonClockUnset || !strings.Contains(why, "too far ahead")) {
			t.Fatalf("%s: reason %q", c.name, why)
		}
	}
	r := Request{ID: "a", Cmd: "GET_TREE", Args: json.RawMessage(put), ExpiresAt: time.Unix(3600, 0)}
	if why := Check(r, time.Unix(0, 0)); why != ReasonClockUnset {
		t.Fatalf("unset clock: %q", why)
	}
}

func TestSeenRunsAnIDOnce(t *testing.T) {
	now := time.Now()
	s := NewSeen(2)
	if !s.AddUntil("a", now.Add(time.Minute), now) || s.AddUntil("a", now.Add(time.Minute), now) {
		t.Fatal("an id is new once")
	}
	// the record survives a restart, in the form IDs gives
	again := NewSeen(2, s.IDs()...)
	if again.AddUntil("a", now.Add(time.Minute), now) {
		t.Fatal("a stored id is still known")
	}
	// an id whose command has long expired is forgotten, and the oldest go first at the bound
	if !NewSeen(2, "old "+"1").AddUntil("old", now.Add(time.Minute), now) {
		t.Fatal("an expired id is dropped")
	}
	s.AddUntil("b", now.Add(time.Minute), now)
	s.AddUntil("c", now.Add(time.Minute), now)
	if !s.AddUntil("a", now.Add(time.Minute), now) {
		t.Fatal("the oldest id went when the bound was reached")
	}
}
