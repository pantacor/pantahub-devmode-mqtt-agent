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
	"errors"
	"fmt"

	"github.com/pantacor/pantahub-devmode-mqtt-agent/internal/vibeops"
)

// Error codes the Hub knows.
const (
	CodeNotAllowed        = "DEV_MODE_NOT_ALLOWED"
	CodeNotInDevMode      = "NOT_IN_DEV_MODE"
	CodeAgentSelf         = "AGENT_SELF"
	CodeBusy              = "BUSY"
	CodeNotFound          = "NOT_FOUND"
	CodeInvalidPath       = "INVALID_PATH"
	CodeTooLarge          = "PAYLOAD_TOO_LARGE"
	CodeNoSpace           = "NO_SPACE"
	CodeObjectMissing     = "OBJECT_MISSING"
	CodeChangedDuringRead = "CHANGED_DURING_READ"
	CodeApplyFailed       = "APPLY_FAILED"
	CodeInternal          = "INTERNAL"
	CodePermissionDenied  = "PERMISSION_DENIED"
	CodeInvalidArgument   = "INVALID_ARGUMENT"
	CodeHostNotAllowed    = "HOST_NOT_ALLOWED"
	CodeApplyNotFound     = "APPLY_NOT_FOUND"
	CodeNotSupported      = "NOT_SUPPORTED"
)

// Error is the error of a command, as the Hub reads it:
// {"error":{"code","message","retryable","details"?}}.
type Error struct {
	Code      string         `json:"code"`
	Message   string         `json:"message"`
	Retryable bool           `json:"retryable"`
	Details   map[string]any `json:"details,omitempty"`
}

func (e *Error) Error() string { return e.Code + ": " + e.Message }

func errf(code, format string, args ...any) *Error {
	return &Error{Code: code, Message: fmt.Sprintf(format, args...)}
}

func retryable(e *Error) *Error {
	e.Retryable = true
	return e
}

// with adds a detail to e.
func (e *Error) with(key string, v any) *Error {
	if e.Details == nil {
		e.Details = map[string]any{}
	}
	e.Details[key] = v
	return e
}

// hubCode is the Hub's name for a vibe-ops error code.
var hubCode = map[string]string{
	vibeops.CodeInvalidArgument:  CodeInvalidArgument,
	vibeops.CodeInvalidPath:      CodeInvalidPath,
	vibeops.CodeNotFound:         CodeNotFound,
	vibeops.CodeNotInDevmode:     CodeNotInDevMode,
	vibeops.CodePermissionDenied: CodePermissionDenied,
	vibeops.CodeNotAllowed:       CodeNotAllowed,
	vibeops.CodeNoSpace:          CodeNoSpace,
	vibeops.CodeFailed:           CodeInternal,
	vibeops.CodeInternal:         CodeInternal,
}

// fromOps turns an error of a vibe-ops call into the Hub's. A socket that
// is not there is BUSY and retryable: vibe-ops is starting or restarting.
func fromOps(err error) *Error {
	if err == nil {
		return nil
	}
	var de *vibeops.Error
	switch {
	case errors.As(err, &de):
		code, ok := hubCode[de.Code]
		if !ok {
			code = CodeInternal
		}
		e := errf(code, "%s", de.Message)
		if !ok || de.Code == vibeops.CodeFailed {
			e.with("cause", de.Code)
		}
		return e
	case errors.Is(err, vibeops.ErrUnreachable):
		return retryable(errf(CodeBusy, "vibe-ops is not running on the device; try again when it is: %v", err))
	}
	return retryable(errf(CodeInternal, "%v", err))
}
