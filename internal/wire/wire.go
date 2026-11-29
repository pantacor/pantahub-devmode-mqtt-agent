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

// Package wire turns the Hub's MQTT commands into calls of vibe-ops and
// the answers back into the shapes the Hub reads. The connector has no device
// code of its own: what it does on the device it asks vibe-ops for. What
// is the Hub's (its objects, its upload links, its result shapes and error
// codes) it does here. The mapping is the table in docs/ops.md.
package wire

import (
	"context"
	"encoding/json"
	"io"
	"strings"
	"sync"
	"time"

	"github.com/pantacor/pantahub-devmode-mqtt-agent/internal/commands"
	"github.com/pantacor/pantahub-devmode-mqtt-agent/internal/vibeops"
)

const (
	// maxRunning is how many commands run at once; the Hub keeps at most four
	// waiting ones per device, so the reads still find room.
	maxRunning = 8
	// defaultResult bounds a result unless the Hub asks for another size with
	// max_result_bytes.
	defaultResult = 192 << 10
	// minResult and maxResult bound max_result_bytes: below the floor one log
	// line may not fit, the ceiling keeps the answer under the broker's
	// 512 KiB packet limit.
	minResult = 64 << 10
	maxResult = 400 << 10
	// resultOverhead is what the envelope and the cursor add to a result.
	resultOverhead = 2 << 10
)

// Objects moves Hub objects: the signed URLs the Hub hands out.
type Objects interface {
	DownloadObject(ctx context.Context, signedURL string, w io.Writer) (int64, error)
	UploadObject(ctx context.Context, signedURL string, body io.Reader, size int64) error
}

// Options is what a connector needs.
type Options struct {
	// Ops is the vibe-ops client.
	Ops *vibeops.Client
	// Objects moves the Hub's objects.
	Objects Objects
	// HubHost is the only host objects are fetched from.
	HubHost string
	// TempDir is where downloaded objects wait for vibe-ops to take them.
	TempDir string
	// Self names the connector's own service, which the Hub may not stop.
	Self []string
}

// args is a request's arguments, one raw value per key.
type args map[string]json.RawMessage

// get decodes the value of key into v; a missing key leaves v alone.
func (a args) get(key string, v any) *Error {
	raw, ok := a[key]
	if !ok || string(raw) == "null" {
		return nil
	}
	if err := json.Unmarshal(raw, v); err != nil {
		return errf(CodeInvalidArgument, "bad %s: %v", key, err)
	}
	return nil
}

func (a args) str(key string) string {
	var s string
	_ = a.get(key, &s)
	return s
}

// call is one Hub command being run.
type call struct {
	ctx   context.Context
	a     args
	limit int // bytes the answer may take
}

// budget is the room a handler has for its own result.
func (c *call) budget() int { return c.limit - resultOverhead }

// decode reads all the args into v.
func (c *call) decode(v any) *Error {
	b, _ := json.Marshal(c.a)
	if err := json.Unmarshal(b, v); err != nil {
		return errf(CodeInvalidArgument, "bad args: %v", err)
	}
	return nil
}

// reply is a handler's answer: the result and a log cursor, if any.
type reply struct {
	result any
	cursor string
}

type handler func(c *call) (reply, *Error)

// mapping is one Hub command: whether it names a container, and its handler.
type mapping struct {
	container bool
	run       handler
}

// Connector answers the Hub's commands with vibe-ops.
type Connector struct {
	ops     *vibeops.Client
	objects Objects
	hubHost string
	tempDir string
	self    map[string]bool
	table   map[string]mapping
	slots   chan struct{}
	wg      sync.WaitGroup
	bg      context.Context
	stop    context.CancelFunc

	// init is the service manager vibe-ops reported, which names the logs.
	mu   sync.Mutex
	init string
}

// New returns a connector.
func New(o Options) *Connector {
	c := &Connector{ops: o.Ops, objects: o.Objects, hubHost: o.HubHost, tempDir: o.TempDir, self: map[string]bool{}, slots: make(chan struct{}, maxRunning)}
	if c.ops == nil {
		c.ops = &vibeops.Client{}
	}
	for _, n := range o.Self {
		c.self[n] = true
	}
	c.bg, c.stop = context.WithCancel(context.Background())
	c.table = c.commands()
	return c
}

func (c *Connector) commands() map[string]mapping {
	return map[string]mapping{
		"DEVMODE_STATUS":   {run: c.status},
		"DEV_BEGIN":        {run: c.begin},
		"DEV_END":          {run: c.end},
		"LIST_REVISIONS":   {run: c.revisions},
		"DESCRIBE":         {run: c.describe},
		"JOB_PROGRESS":     {run: c.jobProgress},
		"APPLY_CHANGES":    {container: true, run: c.applyChanges},
		"RESET":            {container: true, run: c.reset},
		"LS":               {container: true, run: c.ls},
		"STAT":             {container: true, run: c.stat},
		"HASH":             {container: true, run: c.hash},
		"GET_FILE":         {container: true, run: c.getFile},
		"GET_TREE":         {container: true, run: c.getTree},
		"PUT_FILE":         {container: true, run: c.putFile},
		"CONTAINER_STATUS": {run: c.serviceStatus},
		"CONTAINER_CTL":    {container: true, run: c.serviceCtl},
		"READ_LOGS":        {run: c.readLogs},
		"EXEC":             {container: true, run: c.exec},
	}
}

// Handles reports whether cmd is a Hub command of this connector. Others get
// a rejected answer the Hub reads as "not supported".
func (c *Connector) Handles(cmd string) bool {
	_, ok := c.table[cmd]
	return ok
}

// Close stops uploads and waits for the commands being run.
func (c *Connector) Close() {
	c.stop()
	c.wg.Wait()
}

// Submit runs req on its own goroutine and calls publish with the answer. wait
// is how long the command may live from now (until its expiry).
func (c *Connector) Submit(parent context.Context, req commands.Request, wait time.Duration, publish func(commands.Result)) {
	deadline := time.Now().Add(wait)
	c.wg.Add(1)
	go func() {
		defer c.wg.Done()
		ctx, cancel := context.WithDeadline(parent, deadline)
		defer cancel()
		publish(c.Do(ctx, req))
	}()
}

// resultLimit reads max_result_bytes, clamped.
func resultLimit(a args) int {
	var n int
	if a.get("max_result_bytes", &n) != nil || n <= 0 {
		return defaultResult
	}
	return min(max(n, minResult), maxResult)
}

// Do runs req and returns the answer for the Hub.
func (c *Connector) Do(ctx context.Context, req commands.Request) (res commands.Result) {
	m, ok := c.table[req.Cmd]
	if !ok {
		return errorResult(req, errf(CodeNotSupported, "command %q is not supported by this agent", req.Cmd))
	}
	a := args{}
	if len(req.Args) > 0 && string(req.Args) != "null" {
		if err := json.Unmarshal(req.Args, &a); err != nil {
			return errorResult(req, errf(CodeInvalidArgument, "bad args: %v", err))
		}
	}
	if m.container {
		if e := nameArg("container", a.str("container")); e != nil {
			return errorResult(req, e)
		}
	}
	select {
	case c.slots <- struct{}{}:
		defer func() { <-c.slots }()
	default:
		return errorResult(req, retryable(errf(CodeBusy, "the agent is running too many commands")))
	}
	defer func() {
		if p := recover(); p != nil {
			res = errorResult(req, errf(CodeInternal, "command failed: %v", p))
		}
	}()
	cl := &call{ctx: ctx, a: a, limit: resultLimit(a)}
	rep, e := m.run(cl)
	if e != nil {
		return errorResult(req, e)
	}
	env := map[string]any{"result": rep.result}
	if rep.cursor != "" {
		env["cursor"] = rep.cursor
	}
	b, err := json.Marshal(env)
	if err != nil {
		return errorResult(req, errf(CodeInternal, "%v", err))
	}
	if len(b) > cl.limit {
		return errorResult(req, errf(CodeTooLarge, "result is %d bytes, the limit is %d", len(b), cl.limit))
	}
	return commands.Result{ID: req.ID, Cmd: req.Cmd, Status: commands.StatusOK, Code: 200, Output: b}
}

func errorResult(req commands.Request, e *Error) commands.Result {
	b, _ := json.Marshal(map[string]any{"error": e})
	return commands.Result{ID: req.ID, Cmd: req.Cmd, Status: commands.StatusError, Code: 500, Output: b, Error: e.Code + ": " + e.Message}
}

// nameArg checks a container or service name: a single path element.
func nameArg(what, name string) *Error {
	if name == "" || len(name) > 128 || strings.ContainsAny(name, "/\x00") || name == "." || name == ".." {
		return errf(CodeInvalidArgument, "bad %s name %q", what, name)
	}
	return nil
}

// do calls an op of vibe-ops and decodes its result into out.
func (c *Connector) do(ctx context.Context, op string, a, out any) *Error {
	return fromOps(c.ops.Call(ctx, op, a, out))
}

// restartList is the Hub's restart: true restarts the container the command
// names, a list is passed on.
func (c *call) restartList() ([]string, *Error) {
	raw, ok := c.a["restart"]
	if !ok || string(raw) == "null" {
		return nil, nil
	}
	var yes bool
	if json.Unmarshal(raw, &yes) == nil {
		if yes {
			return []string{c.a.str("container")}, nil
		}
		return nil, nil
	}
	var list []string
	if err := json.Unmarshal(raw, &list); err != nil {
		return nil, errf(CodeInvalidArgument, "restart is a bool or a list of services")
	}
	for _, n := range list {
		if e := nameArg("service", n); e != nil {
			return nil, e
		}
	}
	return list, nil
}
