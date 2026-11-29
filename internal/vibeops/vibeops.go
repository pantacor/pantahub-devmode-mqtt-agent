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

// Package vibeops talks to the vibe-ops daemon over its unix socket: one JSON
// request per connection, {"op","args"}, answered with {"result"} or
// {"error":{"code","message","index"?}}. The ops are those of vibe-ops'
// SPEC.md; this package knows nothing about them.
package vibeops

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"time"
)

// DefaultSocket is where vibe-ops listens unless its config says otherwise.
const DefaultSocket = "/run/vibe-ops.sock"

// MaxRequest is the largest request vibe-ops reads.
const MaxRequest = 4 << 20

// maxAnswer bounds what is read back: a get of 1 MiB in base64, an exec with
// two 256 KiB outputs, a log read of 1000 lines.
const maxAnswer = 16 << 20

// Error codes of vibe-ops.
const (
	CodeInvalidArgument  = "INVALID_ARGUMENT"
	CodeInvalidPath      = "INVALID_PATH"
	CodeNotFound         = "NOT_FOUND"
	CodeNotInDevmode     = "NOT_IN_DEVMODE"
	CodePermissionDenied = "PERMISSION_DENIED"
	CodeNotAllowed       = "NOT_ALLOWED"
	CodeNoSpace          = "NO_SPACE"
	CodeFailed           = "FAILED"
	CodeInternal         = "INTERNAL"
)

// Error is an error answer of vibe-ops.
type Error struct {
	Code    string `json:"code"`
	Message string `json:"message"`
	// Index is the op of an apply that failed, or nil.
	Index *int `json:"index,omitempty"`
}

func (e *Error) Error() string { return e.Code + ": " + e.Message }

// ErrUnreachable wraps the error of a socket that cannot be reached: the
// daemon is not running yet, or restarting.
var ErrUnreachable = errors.New("vibe-ops is not reachable")

// Client calls ops on one socket. The zero value uses DefaultSocket.
type Client struct {
	Socket string
	// Timeout bounds a call when ctx has no earlier deadline; 0 is 10 minutes,
	// longer than the longest exec vibe-ops allows.
	Timeout time.Duration
}

func (c *Client) socket() string {
	if c.Socket == "" {
		return DefaultSocket
	}
	return c.Socket
}

// Call sends op with args and decodes the result into out (when not nil).
// An answer with an error is an *Error; a socket that cannot be dialled is
// ErrUnreachable.
func (c *Client) Call(ctx context.Context, op string, args, out any) error {
	raw, err := c.Raw(ctx, op, args)
	if err != nil {
		return err
	}
	if out == nil {
		return nil
	}
	if err := json.Unmarshal(raw, out); err != nil {
		return fmt.Errorf("vibe-ops %s: bad result: %w", op, err)
	}
	return nil
}

// Raw is Call that hands back the result as it came.
func (c *Client) Raw(ctx context.Context, op string, args any) (json.RawMessage, error) {
	req := map[string]any{"op": op}
	if args != nil {
		req["args"] = args
	}
	body, err := json.Marshal(req)
	if err != nil {
		return nil, err
	}
	if len(body) > MaxRequest {
		return nil, &Error{Code: CodeInvalidArgument, Message: fmt.Sprintf("the request is %d bytes, vibe-ops reads at most %d", len(body), MaxRequest)}
	}
	timeout := c.Timeout
	if timeout <= 0 {
		timeout = 10 * time.Minute
	}
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	var d net.Dialer
	conn, err := d.DialContext(ctx, "unix", c.socket())
	if err != nil {
		return nil, fmt.Errorf("%w at %s: %v", ErrUnreachable, c.socket(), err)
	}
	defer func() { _ = conn.Close() }()
	stop := context.AfterFunc(ctx, func() { _ = conn.Close() })
	defer stop()
	if _, err := conn.Write(body); err != nil {
		return nil, fmt.Errorf("vibe-ops %s: %w", op, err)
	}
	// the daemon reads until it has a whole JSON value; closing our side
	// tells one that waits for the end of input
	if uc, ok := conn.(*net.UnixConn); ok {
		_ = uc.CloseWrite()
	}
	data, err := io.ReadAll(io.LimitReader(conn, maxAnswer+1))
	if err != nil && len(data) == 0 {
		if ctx.Err() != nil {
			return nil, fmt.Errorf("vibe-ops %s: %w", op, ctx.Err())
		}
		return nil, fmt.Errorf("vibe-ops %s: %w", op, err)
	}
	if len(data) > maxAnswer {
		return nil, fmt.Errorf("vibe-ops %s: the answer is larger than %d bytes", op, maxAnswer)
	}
	var ans struct {
		Result json.RawMessage `json:"result"`
		Error  *Error          `json:"error"`
	}
	if err := json.Unmarshal(data, &ans); err != nil {
		return nil, fmt.Errorf("vibe-ops %s: bad answer: %w", op, err)
	}
	if ans.Error != nil {
		return nil, ans.Error
	}
	return ans.Result, nil
}
