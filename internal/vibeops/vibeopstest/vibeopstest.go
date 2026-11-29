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

// Package vibeopstest is a fake vibe-ops for tests: a unix socket in a temp
// dir that answers each op with the function a test gave for it. It runs no
// tools and touches no path outside its temp dir.
package vibeopstest

import (
	"encoding/json"
	"net"
	"path/filepath"
	"sync"
	"testing"

	"github.com/pantacor/pantahub-devmode-mqtt-agent/internal/vibeops"
)

// Args is the args of one request.
type Args map[string]any

// Handler answers one op: a result, or an error.
type Handler func(a Args) (any, *vibeops.Error)

// Call is a request the fake got.
type Call struct {
	Op   string
	Args Args
}

// Server is the fake daemon.
type Server struct {
	Socket string

	mu       sync.Mutex
	handlers map[string]Handler
	calls    []Call
	ln       net.Listener
}

// New starts a fake on a socket in a temp dir of t; it stops with the test.
func New(t testing.TB) *Server {
	t.Helper()
	s := &Server{Socket: filepath.Join(t.TempDir(), "ops.sock"), handlers: map[string]Handler{}}
	s.Start(t)
	t.Cleanup(s.Stop)
	return s
}

// Client is a client of this fake.
func (s *Server) Client() *vibeops.Client { return &vibeops.Client{Socket: s.Socket} }

// Handle sets the answer of op.
func (s *Server) Handle(op string, h Handler) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.handlers[op] = h
}

// Result makes op always answer v.
func (s *Server) Result(op string, v any) {
	s.Handle(op, func(Args) (any, *vibeops.Error) { return v, nil })
}

// Fail makes op always answer an error.
func (s *Server) Fail(op, code, message string) {
	s.Handle(op, func(Args) (any, *vibeops.Error) { return nil, &vibeops.Error{Code: code, Message: message} })
}

// Calls is the requests so far.
func (s *Server) Calls() []Call {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]Call{}, s.calls...)
}

// CallsOf is the args of the requests for op so far.
func (s *Server) CallsOf(op string) []Args {
	var out []Args
	for _, c := range s.Calls() {
		if c.Op == op {
			out = append(out, c.Args)
		}
	}
	return out
}

// Stop closes the socket, as a stopped daemon would.
func (s *Server) Stop() {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.ln != nil {
		_ = s.ln.Close()
		s.ln = nil
	}
}

// Start listens again after Stop, as a restarted daemon would.
func (s *Server) Start(t testing.TB) {
	t.Helper()
	ln, err := net.Listen("unix", s.Socket)
	if err != nil {
		t.Fatal(err)
	}
	s.mu.Lock()
	s.ln = ln
	s.mu.Unlock()
	go s.serve(ln)
}

func (s *Server) serve(ln net.Listener) {
	for {
		conn, err := ln.Accept()
		if err != nil {
			return
		}
		go s.answer(conn)
	}
}

func (s *Server) answer(conn net.Conn) {
	defer func() { _ = conn.Close() }()
	var req struct {
		Op   string `json:"op"`
		Args Args   `json:"args"`
	}
	if err := json.NewDecoder(conn).Decode(&req); err != nil {
		return
	}
	if req.Args == nil {
		req.Args = Args{}
	}
	s.mu.Lock()
	s.calls = append(s.calls, Call{Op: req.Op, Args: req.Args})
	h := s.handlers[req.Op]
	s.mu.Unlock()
	var out any
	if h == nil {
		out = map[string]any{"error": &vibeops.Error{Code: vibeops.CodeInvalidArgument, Message: "unknown op " + req.Op}}
	} else if res, e := h(req.Args); e != nil {
		out = map[string]any{"error": e}
	} else {
		out = map[string]any{"result": res}
	}
	_ = json.NewEncoder(conn).Encode(out)
}

// Str is a string arg, "" when it is not there.
func (a Args) Str(k string) string { v, _ := a[k].(string); return v }

// Bool is a bool arg.
func (a Args) Bool(k string) bool { v, _ := a[k].(bool); return v }

// Int is a number arg, def when it is not there.
func (a Args) Int(k string, def int) int {
	if v, ok := a[k].(float64); ok {
		return int(v)
	}
	return def
}
