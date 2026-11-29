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
	"encoding/base64"
	"encoding/json"
	"fmt"
	"time"
	"unicode/utf8"
)

// Service statuses as the Hub shows containers.
const (
	StatusStarted = "STARTED"
	StatusStopped = "STOPPED"
	StatusError   = "ERROR"
	StatusUnknown = "UNKNOWN"
)

// hubStatus is the Hub's word for a vibe-ops service state.
func hubStatus(state string) string {
	switch state {
	case "started":
		return StatusStarted
	case "stopped":
		return StatusStopped
	case "failed":
		return StatusError
	}
	return StatusUnknown
}

func (c *Connector) serviceStatus(cl *call) (reply, *Error) {
	name := cl.a.str("container")
	a := map[string]any{}
	if name != "" {
		if e := nameArg("service", name); e != nil {
			return reply{}, e
		}
		a["service"] = name
	}
	var out struct {
		Services []serviceState `json:"services"`
	}
	if e := c.do(cl.ctx, "service_status", a, &out); e != nil {
		return reply{}, e
	}
	list := []map[string]any{}
	for _, s := range out.Services {
		list = append(list, serviceEntry(s))
	}
	return reply{result: list}, nil
}

// activeState is the systemd name of a state, as the Hub's entries carry it.
var activeState = map[string]string{"started": "active", "stopped": "inactive", "failed": "failed"}

// subStateOf is the sub state vibe-ops gave, else the one init scripts
// had before vibe-ops.
func subStateOf(s serviceState) string {
	if s.SubState != "" {
		return s.SubState
	}
	switch s.State {
	case "started":
		return "running"
	case "stopped":
		return "dead"
	}
	return ""
}

// serviceEntry is a service as CONTAINER_STATUS lists it.
func serviceEntry(s serviceState) map[string]any {
	active := activeState[s.State]
	if active == "" {
		active = "unknown"
	}
	return map[string]any{
		"name": s.Name, "description": s.Description, "status": hubStatus(s.State), "active_state": active,
		"sub_state": subStateOf(s), "main_pid": s.MainPID, "exec_main_start_timestamp": s.Since, "n_restarts": s.NRestarts,
	}
}

func (c *Connector) serviceCtl(cl *call) (reply, *Error) {
	name, action := cl.a.str("container"), cl.a.str("action")
	if action != "start" && action != "stop" && action != "restart" {
		return reply{}, errf(CodeInvalidArgument, `action must be "start", "stop" or "restart"`)
	}
	if action == "stop" && c.self[name] {
		return reply{}, errf(CodeAgentSelf, "stopping %q would end this connection", name)
	}
	var res serviceState
	if e := c.do(cl.ctx, "service_ctl", map[string]any{"service": name, "action": action}, &res); e != nil {
		if e.Code == CodePermissionDenied {
			// vibe-ops will not stop or restart itself: the Hub would lose the device
			e.Code = CodeAgentSelf
		}
		return reply{}, e
	}
	out := map[string]any{"status": "ok", "rebooting": false}
	if action != "stop" {
		started := res.State == "started" || res.State == "unknown"
		out["started"] = started
		if !started {
			out["warnings"] = []string{fmt.Sprintf("the service reports %s after the %s; read its logs", hubStatus(res.State), action)}
		}
	}
	return reply{result: out, cursor: c.mark(cl.ctx, []string{name})}, nil
}

func (c *Connector) exec(cl *call) (reply, *Error) {
	var a struct {
		Container string            `json:"container"`
		Argv      []string          `json:"argv"`
		StdinB64  string            `json:"stdin_b64"`
		TimeoutS  int               `json:"timeout_s"`
		MaxOutput int               `json:"max_output"`
		Cwd       string            `json:"cwd"`
		Env       map[string]string `json:"env"`
	}
	if e := cl.decode(&a); e != nil {
		return reply{}, e
	}
	if len(a.Argv) == 0 || len(a.Argv) > 256 {
		return reply{}, errf(CodeInvalidArgument, "argv needs 1..256 elements")
	}
	if a.TimeoutS <= 0 {
		a.TimeoutS = 30
	}
	if a.TimeoutS > 180 {
		return reply{}, errf(CodeInvalidArgument, "timeout_s is at most 180")
	}
	if a.MaxOutput <= 0 {
		a.MaxOutput = 16384
	}
	if a.MaxOutput > 40960 {
		return reply{}, errf(CodeInvalidArgument, "max_output is at most 40960")
	}
	if _, err := base64.StdEncoding.DecodeString(a.StdinB64); err != nil {
		return reply{}, errf(CodeInvalidArgument, "bad stdin_b64")
	}
	req := map[string]any{"argv": a.Argv, "timeout_s": a.TimeoutS}
	if a.StdinB64 != "" {
		req["stdin_base64"] = a.StdinB64
	}
	if a.Cwd != "" {
		req["cwd"] = a.Cwd
	}
	if len(a.Env) > 0 {
		req["env"] = a.Env
	}
	var res struct {
		ExitCode        int     `json:"exit_code"`
		Signal          int     `json:"signal"`
		TimedOut        bool    `json:"timed_out"`
		Stdout          *string `json:"stdout"`
		Stderr          *string `json:"stderr"`
		StdoutB64       *string `json:"stdout_base64"`
		StderrB64       *string `json:"stderr_base64"`
		StdoutTruncated bool    `json:"stdout_truncated"`
		StderrTruncated bool    `json:"stderr_truncated"`
	}
	start := time.Now()
	if e := c.do(cl.ctx, "exec", req, &res); e != nil {
		if e.Code == CodeNotFound {
			e.Code = CodeInvalidArgument
			e.Message = "cannot run " + a.Argv[0] + ": " + e.Message
		}
		return reply{}, e
	}
	out := map[string]any{"exit_code": nil, "signal": nil, "timed_out": res.TimedOut, "duration_ms": time.Since(start).Milliseconds()}
	if res.Signal > 0 {
		out["signal"] = res.Signal
	} else {
		out["exit_code"] = res.ExitCode
	}
	cut := map[string]bool{}
	for _, o := range []struct {
		name      string
		text, b64 *string
		opsCut    bool
	}{{"stdout", res.Stdout, res.StdoutB64, res.StdoutTruncated}, {"stderr", res.Stderr, res.StderrB64, res.StderrTruncated}} {
		data, enc, clipped := output(o.text, o.b64, a.MaxOutput)
		out[o.name], out[o.name+"_encoding"] = data, enc
		cut[o.name] = clipped || o.opsCut
	}
	if cut["stdout"] || cut["stderr"] {
		out["truncated"] = cut
	}
	var touched []string
	if a.Container != "" {
		touched = []string{a.Container}
	}
	return reply{result: out, cursor: c.mark(cl.ctx, touched)}, nil
}

// clip cuts s to at most n bytes, on a character boundary.
// output is one stream of exec as the Hub reads it: text when the bytes are
// text, else base64, cut to max bytes.
func output(text, b64 *string, limit int) (data, encoding string, cut bool) {
	var raw []byte
	switch {
	case text != nil:
		raw = []byte(*text)
	case b64 != nil:
		raw, _ = base64.StdEncoding.DecodeString(*b64)
	}
	if len(raw) > limit {
		cut = true
		n := limit
		if utf8.Valid(raw) {
			for n > 0 && !utf8.RuneStart(raw[n]) {
				n--
			}
		}
		raw = raw[:n]
	}
	if asText(raw) {
		return string(raw), "text", cut
	}
	return base64.StdEncoding.EncodeToString(raw), "base64", cut
}

// asText says whether b goes out as text: valid UTF-8 that is not larger in
// JSON than as base64 (control characters grow up to six times).
func asText(b []byte) bool {
	if !utf8.Valid(b) {
		return false
	}
	enc, _ := json.Marshal(string(b))
	return len(enc) <= base64.StdEncoding.EncodedLen(len(b))+2
}
