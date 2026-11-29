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

package vibeops_test

import (
	"context"
	"errors"
	"testing"

	"github.com/pantacor/pantahub-devmode-mqtt-agent/internal/vibeops"
	"github.com/pantacor/pantahub-devmode-mqtt-agent/internal/vibeops/vibeopstest"
)

func TestCall(t *testing.T) {
	s := vibeopstest.New(t)
	s.Handle("put", func(a vibeopstest.Args) (any, *vibeops.Error) {
		return map[string]any{"path": a.Str("path"), "size": len(a.Str("text"))}, nil
	})
	var out struct {
		Path string
		Size int
	}
	if err := s.Client().Call(context.Background(), "put", map[string]any{"path": "etc/motd", "text": "hi\n"}, &out); err != nil || out.Path != "etc/motd" || out.Size != 3 {
		t.Fatalf("%+v %v", out, err)
	}
	if c := s.CallsOf("put"); len(c) != 1 || c[0].Str("text") != "hi\n" {
		t.Fatalf("calls %v", c)
	}
}

func TestErrorsCarryTheCodeAndIndex(t *testing.T) {
	s := vibeopstest.New(t)
	s.Handle("apply", func(vibeopstest.Args) (any, *vibeops.Error) {
		i := 2
		return nil, &vibeops.Error{Code: vibeops.CodeInvalidPath, Message: "outside", Index: &i}
	})
	err := s.Client().Call(context.Background(), "apply", nil, nil)
	var e *vibeops.Error
	if !errors.As(err, &e) || e.Code != vibeops.CodeInvalidPath || e.Index == nil || *e.Index != 2 {
		t.Fatalf("%v", err)
	}
}

func TestUnreachableUntilTheDaemonIsBack(t *testing.T) {
	s := vibeopstest.New(t)
	s.Result("describe", map[string]any{})
	s.Stop()
	if err := s.Client().Call(context.Background(), "describe", nil, nil); !errors.Is(err, vibeops.ErrUnreachable) {
		t.Fatalf("stopped: %v", err)
	}
	s.Start(t)
	if err := s.Client().Call(context.Background(), "describe", nil, nil); err != nil {
		t.Fatalf("restarted: %v", err)
	}
}
