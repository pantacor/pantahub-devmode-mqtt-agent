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
	"encoding/json"
	"strings"
)

// devmodeRevision is the name the Hub shows while a session is on.
const devmodeRevision = "devmode/system"

// Description is the answer of vibe-ops' describe.
type Description struct {
	Platform struct {
		ID         string         `json:"id"`
		VersionID  string         `json:"version_id"`
		PrettyName string         `json:"pretty_name"`
		BuildID    string         `json:"build_id"`
		Arch       string         `json:"arch"`
		Libc       string         `json:"libc"`
		Init       string         `json:"init"`
		Uname      map[string]any `json:"uname"`
	} `json:"platform"`
	Devmode struct {
		Enabled bool     `json:"enabled"`
		Active  bool     `json:"active"`
		Saved   bool     `json:"saved"`
		Folders []string `json:"folders"`
	} `json:"devmode"`
	Services []serviceState `json:"services"`
	// ServicesTotal counts the services before the cap on Services.
	ServicesTotal int `json:"services_total"`
	// ServicesAllowlist is true when the config limits the services.
	ServicesAllowlist bool            `json:"services_allowlist"`
	SDK               json.RawMessage `json:"sdk"`
	// Instructions is the image's text for coding tools; nil when it has none.
	Instructions          *string `json:"instructions"`
	InstructionsTruncated bool    `json:"instructions_truncated"`
}

type serviceState struct {
	Name        string `json:"name"`
	State       string `json:"state"`
	Description string `json:"description"`
	SubState    string `json:"sub_state"`
	MainPID     int    `json:"main_pid"`
	NRestarts   int    `json:"n_restarts"`
	Since       string `json:"since"`
}

// Version is the image version the Hub shows as the revision: VERSION_ID,
// else BUILD_ID, else "0".
func (d *Description) Version() string {
	switch {
	case d.Platform.VersionID != "":
		return d.Platform.VersionID
	case d.Platform.BuildID != "":
		return d.Platform.BuildID
	}
	return "0"
}

// SDKDescriptor is the SDK file as vibe-ops passes it, with kind "image".
func (d *Description) SDKDescriptor() map[string]any {
	out := map[string]any{}
	_ = json.Unmarshal(d.SDK, &out)
	if out == nil {
		out = map[string]any{}
	}
	out["kind"] = "image"
	return out
}

// Describe asks vibe-ops for the device's state.
func (c *Connector) Describe(ctx context.Context) (*Description, *Error) {
	var d Description
	if e := c.do(ctx, "describe", nil, &d); e != nil {
		return nil, e
	}
	c.mu.Lock()
	c.init = d.Platform.Init
	c.mu.Unlock()
	return &d, nil
}

func containers(list []serviceState) []any {
	out := []any{}
	for _, s := range list {
		out = append(out, map[string]any{"name": s.Name})
	}
	return out
}

func (c *Connector) status(cl *call) (reply, *Error) {
	d, e := c.Describe(cl.ctx)
	if e != nil {
		return reply{}, e
	}
	out := map[string]any{
		"enabled": d.Devmode.Enabled, "active": d.Devmode.Active, "devmode": d.Devmode.Active,
		"base": d.Version(), "sdk": d.SDKDescriptor(), "containers": containers(d.Services),
	}
	if d.Devmode.Active {
		out["on_device"] = devmodeRevision
	}
	return reply{result: out}, nil
}

// describe answers with the SDK and the instructions for coding tools that
// vibe-ops has now; either is null when the image has none.
func (c *Connector) describe(cl *call) (reply, *Error) {
	d, e := c.Describe(cl.ctx)
	if e != nil {
		return reply{}, e
	}
	var sdk any
	if s := strings.TrimSpace(string(d.SDK)); s != "" && s != "null" {
		sdk = d.SDKDescriptor()
	}
	out := map[string]any{"sdk": sdk, "instructions": nil, "instructions_truncated": d.InstructionsTruncated}
	if d.Instructions != nil {
		text, cut := capInstructions(*d.Instructions, maxInstructions)
		out["instructions"] = text
		out["instructions_truncated"] = cut || d.InstructionsTruncated
	}
	return reply{result: out}, nil
}

func (c *Connector) begin(cl *call) (reply, *Error) {
	var a struct {
		Base   string `json:"base"`
		Resume bool   `json:"resume"`
	}
	if e := cl.decode(&a); e != nil {
		return reply{}, e
	}
	d, e := c.Describe(cl.ctx)
	if e != nil {
		return reply{}, e
	}
	if !d.Devmode.Enabled {
		return reply{}, errf(CodeNotAllowed, "devmode is disabled on this device")
	}
	if v := d.Version(); a.Base != "" && a.Base != "0" && a.Base != v {
		return reply{}, errf(CodeNotFound, "revision %q is not on this device; the only revision is %s", a.Base, v)
	}
	if e := c.do(cl.ctx, "begin", map[string]any{"resume": a.Resume}, nil); e != nil {
		return reply{}, e
	}
	out := map[string]any{
		"base": d.Version(), "on_device": devmodeRevision, "containers": containers(d.Services),
		"resumed": a.Resume, "rebooting": false,
	}
	return reply{result: out, cursor: c.mark(cl.ctx, nil)}, nil
}

func (c *Connector) end(cl *call) (reply, *Error) {
	mode := cl.a.str("mode")
	opsMode := map[string]string{"discard": "discard", "keep_running": "keep"}[mode]
	if opsMode == "" {
		return reply{}, errf(CodeInvalidArgument, `mode must be "discard" or "keep_running"`)
	}
	d, e := c.Describe(cl.ctx)
	if e != nil {
		return reply{}, e
	}
	var res struct {
		Warning string `json:"warning"`
	}
	if e := c.do(cl.ctx, "end", map[string]any{"mode": opsMode}, &res); e != nil {
		return reply{}, e
	}
	out := map[string]any{"mode": mode, "rebooting": false, "base": d.Version()}
	if mode == "keep_running" {
		out["on_device"] = devmodeRevision
	} else {
		out["revision"] = d.Version()
	}
	if res.Warning != "" {
		out["warnings"] = []string{res.Warning}
	}
	return reply{result: out, cursor: c.mark(cl.ctx, nil)}, nil
}

// revisions is the one revision of a plain image.
func (c *Connector) revisions(cl *call) (reply, *Error) {
	d, e := c.Describe(cl.ctx)
	if e != nil {
		return reply{}, e
	}
	v := d.Version()
	rev := map[string]any{
		"revision": v, "commit_message": "plain Linux image", "status": "DONE", "status_message": "running", "progress": 100,
		"running": true, "committed": true, "devmode": false, "can_be_base": true,
	}
	return reply{result: map[string]any{"revisions": []any{rev}, "committed": v, "running": v}}, nil
}

// jobProgress says nothing is running: commands run to their end within
// their own call.
func (c *Connector) jobProgress(*call) (reply, *Error) {
	return reply{result: map[string]any{"running": false}}, nil
}
