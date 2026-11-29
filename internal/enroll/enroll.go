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

// Package enroll registers a device with the Hub ahead of the agent's first
// start, and stores its credentials where the agent reads them.
package enroll

import (
	"errors"
	"fmt"
	"os"

	"github.com/pantacor/pantahub-devmode-mqtt-agent/internal/hub"
	"github.com/pantacor/pantahub-devmode-mqtt-agent/internal/state"
)

// ErrRegistered means credentials exist and were not replaced.
var ErrRegistered = errors.New("this device is already registered; use --force to register a new one")

// Request says how to register. With Token the Hub gives the device to the
// token's owner; with User and Password to that user; with neither it
// registers unclaimed and the Hub gives a challenge to claim it with.
type Request struct {
	Token    string
	User     string
	Password string
	// Force replaces existing credentials.
	Force bool
}

// Result is what the Hub answered, without the secret.
type Result struct {
	ID, Nick, Owner string
	// Challenge is set only for a device nobody owns yet. It is for the person
	// running the command: it is never stored or logged.
	Challenge string
}

// Register registers a new device and writes its credentials to dir (mode
// 0600, in a folder of mode 0700).
func Register(h *hub.Client, dir state.Dir, r Request) (Result, error) {
	if c, ok := dir.LoadCreds(); ok && !r.Force {
		return Result{}, fmt.Errorf("%w (%s)", ErrRegistered, state.DeviceID(c.Prn))
	}
	var reg hub.Registration
	var err error
	switch {
	case r.Token != "" && r.User != "":
		return Result{}, errors.New("use either a token or a user, not both")
	case r.User != "":
		var tok string
		if tok, err = h.LoginUser(r.User, r.Password); err != nil {
			return Result{}, fmt.Errorf("login as %s: %w", r.User, err)
		}
		reg, err = h.RegisterAs(tok)
	default:
		h.AutoToken = r.Token
		reg, err = h.Register()
	}
	if err != nil {
		return Result{}, fmt.Errorf("register: %w", err)
	}
	if err := os.MkdirAll(string(dir), 0o700); err != nil {
		return Result{}, err
	}
	if err := os.Chmod(string(dir), 0o700); err != nil {
		return Result{}, err
	}
	if err := dir.StoreCreds(state.Creds{Prn: reg.Prn, Secret: reg.Secret}); err != nil {
		return Result{}, fmt.Errorf("the device registered as %s but its credentials could not be saved: %w", reg.ID, err)
	}
	if err := dir.WriteAtomic(state.DeviceIDFile, []byte(reg.ID)); err != nil {
		return Result{}, err
	}
	res := Result{ID: reg.ID, Nick: reg.Nick, Owner: reg.Owner}
	if reg.Owner == "" {
		res.Challenge = reg.Challenge
	}
	return res, nil
}
