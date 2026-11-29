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
	"encoding/base64"
	"encoding/json"
	"fmt"
	"regexp"
	"strings"
	"time"
	"unicode/utf8"
)

// The device log is the whole system log, a service's log the lines of that
// service; the lines carry the name of their log as src, which the Hub
// treats as an opaque name.
const (
	DeviceLog   = "pantavisor/pantavisor.log"
	defaultTail = 200
	defaultMax  = 500
	maxTail     = 2000
	maxLogGrep  = 256
	maxLine     = 8 << 10
	// opsTail is the most lines vibe-ops hands out in one read.
	opsTail = 1000
)

// ServiceLog is the name a service's log goes by: the journal on systemd,
// the syslog elsewhere.
func ServiceLog(init, service string) string {
	if init == "systemd" {
		return service + "/journal"
	}
	return service + "/syslog"
}

var levelRank = map[string]int{"FATAL": 0, "ERROR": 0, "WARN": 1, "INFO": 2, "DEBUG": 3}

// Level names a vibe-ops log level as Pantavisor names log levels.
func Level(l string) string {
	switch l {
	case "emerg", "alert", "crit", "err":
		return "ERROR"
	case "warning":
		return "WARN"
	case "debug":
		return "DEBUG"
	}
	return "INFO"
}

// ClipLine cuts a line at the length a log line may have.
func ClipLine(l string) string {
	if len(l) <= maxLine {
		return l
	}
	cut := maxLine
	for cut > 0 && !utf8.RuneStart(l[cut]) {
		cut--
	}
	return l[:cut] + "… [truncated]"
}

// LogLine is a line of vibe-ops' logs.
type LogLine struct {
	// Service and PID are empty when vibe-ops does not know them.
	Service string `json:"service"`
	PID     int    `json:"pid"`
	// Cursor is the place after this line.
	Cursor string `json:"cursor"`
	Time   string `json:"time"`
	Level  string `json:"level"`
	Text   string `json:"text"`
}

// LogRead is the answer of vibe-ops' logs.
type LogRead struct {
	Lines  []LogLine `json:"lines"`
	Cursor string    `json:"cursor"`
}

// ownService is how the connector's own service is named in the logs of the
// service manager: with .service on systemd, as an init script elsewhere.
func (c *Connector) ownService(init string) string {
	for n := range c.self {
		if strings.HasSuffix(n, ".service") == (init == "systemd") {
			return n
		}
	}
	return ""
}

// ReadLog reads the log of a service, or every log for "": after a cursor,
// else the last tail lines.
func (c *Connector) ReadLog(ctx context.Context, service, after string, tail int) (LogRead, *Error) {
	a := map[string]any{"tail": min(max(tail, 1), opsTail)}
	if service != "" {
		a["service"] = service
	}
	if after != "" {
		a["cursor"] = after
	}
	var r LogRead
	e := c.do(ctx, "logs", a, &r)
	return r, e
}

// Time is the time of a line: the journal's UTC stamp, or a syslog stamp
// without a year, taken as this year. Zero when there is none.
func (l LogLine) When() time.Time {
	if t, err := time.Parse(time.RFC3339, l.Time); err == nil {
		return t
	}
	if t, err := time.Parse(time.Stamp, l.Time); err == nil {
		return t.AddDate(time.Now().Year(), 0, 0)
	}
	return time.Time{}
}

// cursor marks a place in the logs: a vibe-ops cursor for each log. The
// Hub passes it on unread.
type cursor struct {
	V       int               `json:"v"`
	Journal map[string]string `json:"j,omitempty"`
}

func (c cursor) encode() string {
	b, _ := json.Marshal(c)
	return base64.RawURLEncoding.EncodeToString(b)
}

func decodeCursor(v string) (cursor, *Error) {
	c := cursor{V: 1, Journal: map[string]string{}}
	if v == "" {
		return c, nil
	}
	b, err := base64.RawURLEncoding.DecodeString(v)
	if err != nil {
		b, err = base64.StdEncoding.DecodeString(v)
	}
	if err != nil || json.Unmarshal(b, &c) != nil || c.V != 1 {
		return c, errf(CodeInvalidArgument, "bad cursor")
	}
	if c.Journal == nil {
		c.Journal = map[string]string{}
	}
	return c, nil
}

// Init is the service manager vibe-ops reports: "systemd" or "initd", "" while it cannot be asked.
func (c *Connector) Init(ctx context.Context) string {
	c.mu.Lock()
	init := c.init
	c.mu.Unlock()
	if init == "" {
		if d, e := c.Describe(ctx); e == nil {
			init = d.Platform.Init
		}
	}
	return init
}

// mark is a cursor at the end of the device log and of the logs of the
// named services, so the Hub can read what a command caused. A log that
// cannot be read is left out.
func (c *Connector) mark(ctx context.Context, services []string) string {
	init := c.Init(ctx)
	cur := cursor{V: 1, Journal: map[string]string{}}
	for _, s := range append([]string{""}, services...) {
		name := s
		if s == "" {
			name = c.ownService(init)
		}
		r, e := c.ReadLog(ctx, name, "", 1)
		if e != nil {
			continue
		}
		src := DeviceLog
		if s != "" {
			src = ServiceLog(init, s)
		}
		cur.Journal[src] = r.Cursor
	}
	return cur.encode()
}

type hubLine struct {
	Src  string `json:"src"`
	Text string `json:"text"`
}

func lineSize(l hubLine) int {
	b, _ := json.Marshal(l)
	return len(b) + 1
}

// lineText renders a line: a journal line gets its time in front, the device
// log Pantavisor's line shape; a syslog line has both already.
func lineText(src, init string, l LogLine) string {
	if init != "systemd" {
		return l.Text
	}
	ts := l.Time
	if t := l.When(); !t.IsZero() {
		ts = t.UTC().Format("2006-01-02 15:04:05")
	}
	msg := strings.TrimRight(l.Text, "\r\n")
	if src == DeviceLog {
		return fmt.Sprintf("[%s] %d %s %s", ts, l.PID, Level(l.Level), msg)
	}
	return fmt.Sprintf("[%s] %s", ts, msg)
}

func (c *Connector) readLogs(cl *call) (reply, *Error) {
	var a struct {
		Container string `json:"container"`
		Cursor    string `json:"cursor"`
		Tail      int    `json:"tail"`
		Grep      string `json:"grep"`
		Regex     bool   `json:"regex"`
		Level     string `json:"level"`
		MaxLines  int    `json:"max_lines"`
	}
	if e := cl.decode(&a); e != nil {
		return reply{}, e
	}
	if a.Tail <= 0 {
		a.Tail = defaultTail
	}
	if a.MaxLines <= 0 {
		a.MaxLines = defaultMax
	}
	if a.Tail > maxTail || a.MaxLines > maxTail {
		return reply{}, errf(CodeInvalidArgument, "tail and max_lines are at most %d", maxTail)
	}
	if a.Container != "" {
		if e := nameArg("service", a.Container); e != nil {
			return reply{}, e
		}
	}
	if len(a.Grep) > maxLogGrep {
		return reply{}, errf(CodeInvalidArgument, "grep is at most %d bytes", maxLogGrep)
	}
	var re *regexp.Regexp
	if a.Regex && a.Grep != "" {
		var err error
		if re, err = regexp.Compile(a.Grep); err != nil {
			return reply{}, errf(CodeInvalidArgument, "bad regular expression: %v", err)
		}
	}
	level := -1
	if a.Level != "" {
		r, ok := levelRank[strings.ToUpper(a.Level)]
		if !ok {
			return reply{}, errf(CodeInvalidArgument, "level must be ERROR, WARN, INFO or DEBUG")
		}
		level = r
	}
	cur, e := decodeCursor(a.Cursor)
	if e != nil {
		return reply{}, e
	}
	init := c.Init(cl.ctx)
	src := DeviceLog
	if a.Container != "" {
		src = ServiceLog(init, a.Container)
	}
	accept := func(l LogLine, text string) bool {
		if level >= 0 && src == DeviceLog && levelRank[Level(l.Level)] > level {
			return false
		}
		switch {
		case re != nil:
			return re.MatchString(text)
		case a.Grep != "":
			return strings.Contains(strings.ToLower(text), strings.ToLower(a.Grep))
		}
		return true
	}
	after := cur.Journal[src]
	window := a.Tail
	if a.Grep != "" || level >= 0 {
		window = opsTail // the last tail matches are picked from a wider window
	}
	service := a.Container
	if service == "" {
		service = c.ownService(init)
	}
	r, e := c.ReadLog(cl.ctx, service, after, window)
	if e != nil {
		return reply{}, e
	}
	lines := []hubLine{}
	for _, l := range r.Lines {
		text := lineText(src, init, l)
		if accept(l, text) {
			lines = append(lines, hubLine{Src: src, Text: ClipLine(text)})
		}
	}
	// the newest lines matter: drop the oldest to fit
	keep := a.Tail
	if after != "" {
		keep = a.MaxLines
	}
	truncated := len(lines) > keep
	lines = lines[max(len(lines)-keep, 0):]
	used := 0
	for _, l := range lines {
		used += lineSize(l)
	}
	for used > cl.budget() && len(lines) > 0 {
		used -= lineSize(lines[0])
		lines = lines[1:]
		truncated = true
	}
	next := r.Cursor
	if next == "" {
		next = after
	}
	enc := cursor{V: 1, Journal: map[string]string{src: next}}.encode()
	return reply{result: map[string]any{"lines": lines, "cursor": enc, "truncated": truncated}, cursor: enc}, nil
}
