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
	"context"
	"errors"
	"fmt"
	"net/url"
	"os"
	"regexp"
	"strings"
	"time"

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
	// TwoFactor is set when the user's account needs two-factor login, so the
	// device was registered unowned instead.
	TwoFactor bool
}

// Register registers a new device and writes its credentials to dir (mode
// 0600, in a folder of mode 0700).
func Register(h *hub.Client, dir state.Dir, r Request) (Result, error) {
	if c, ok := dir.LoadCreds(); ok && !r.Force {
		return Result{}, fmt.Errorf("%w (%s)", ErrRegistered, state.DeviceID(c.Prn))
	}
	var reg hub.Registration
	var err error
	twoFactor := false
	switch {
	case r.Token != "" && r.User != "":
		return Result{}, errors.New("use either a token or a user, not both")
	case r.User != "":
		var tok string
		switch tok, err = h.LoginUser(r.User, r.Password); {
		case errors.Is(err, hub.ErrTwoFactor):
			twoFactor = true
			reg, err = h.Register()
		case err != nil:
			return Result{}, fmt.Errorf("login as %s: %w", r.User, err)
		default:
			reg, err = h.RegisterAs(tok)
		}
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
	res := Result{ID: reg.ID, Nick: reg.Nick, Owner: reg.Owner, TwoFactor: twoFactor}
	if reg.Owner == "" {
		res.Challenge = reg.Challenge
	}
	return res, nil
}

// ClaimLink is the web app page that claims a device; empty when web is unknown.
func ClaimLink(web, id, challenge string) string {
	if web == "" {
		return ""
	}
	return strings.TrimRight(web, "/") + "/claim?id=" + url.QueryEscape(id) + "&challenge=" + url.QueryEscape(challenge)
}

// WaitClaimed logs in as the device saved in dir and checks every interval
// until someone owns it, then returns the owner. It stops when ctx ends.
// Errors from the Hub are retried, as the device is not claimed until the
// person has finished in the browser.
func WaitClaimed(ctx context.Context, h *hub.Client, dir state.Dir, id string, interval time.Duration) (string, error) {
	c, ok := dir.LoadCreds()
	if !ok {
		return "", errors.New("no credentials saved")
	}
	h.Creds = c
	loggedIn := false
	for {
		if !loggedIn {
			loggedIn = h.Login() == nil
		}
		if loggedIn {
			if info, err := h.GetDevice(id); err == nil && info.Owner != "" {
				// the nick is what the person knows; the account PRN is the fallback
				if info.OwnerNick != "" {
					return info.OwnerNick, nil
				}
				return info.Owner, nil
			} else if errors.Is(err, hub.ErrUnauthorized) {
				loggedIn = false
			}
		}
		select {
		case <-ctx.Done():
			return "", ctx.Err()
		case <-time.After(interval):
		}
	}
}

var nickPattern = regexp.MustCompile(`^[A-Za-z0-9_+%-]+$`)

// ValidNick checks a nick the way the Hub does, so a typo fails before any request.
func ValidNick(nick string) error {
	if !nickPattern.MatchString(nick) {
		return fmt.Errorf("invalid nick %q: use only letters, digits and - _ + %%", nick)
	}
	return nil
}

// ErrNoOwner means the Hub refused the rename because nobody owns the device yet.
var ErrNoOwner = errors.New("the device has no owner yet: claim it first")

// Rename logs in as the device saved in dir and sets its nick. It returns the
// device id. A nick the Hub refuses comes back with the Hub's reason.
func Rename(h *hub.Client, dir state.Dir, nick string) (string, error) {
	if err := ValidNick(nick); err != nil {
		return "", err
	}
	c, ok := dir.LoadCreds()
	if !ok {
		return "", errors.New("this device is not registered; run pantahub-devmode-agent register first")
	}
	id := state.DeviceID(c.Prn)
	h.Creds = c
	if err := h.Login(); err != nil {
		return id, fmt.Errorf("log in to the Hub: %w", err)
	}
	err := h.SetNick(id, nick)
	var he *hub.HTTPError
	switch {
	case err == nil:
		return id, nil
	case errors.Is(err, hub.ErrForbidden):
		return id, ErrNoOwner
	case errors.As(err, &he) && he.Message != "":
		return id, fmt.Errorf("the Hub refused the nick: %s", he.Message)
	}
	return id, err
}
