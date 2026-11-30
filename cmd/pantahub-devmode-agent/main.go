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

// Command pantahub-devmode-agent connects a device that runs vibe-ops to
// Pantahub, so the Hub's devmode tools work on it.
package main

import (
	"bufio"
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"log"
	"os"
	"os/exec"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/pantacor/pantahub-devmode-mqtt-agent/internal/config"
	"github.com/pantacor/pantahub-devmode-mqtt-agent/internal/enroll"
	"github.com/pantacor/pantahub-devmode-mqtt-agent/internal/hub"
	"github.com/pantacor/pantahub-devmode-mqtt-agent/internal/run"
	"github.com/pantacor/pantahub-devmode-mqtt-agent/internal/state"
)

const usage = `usage: pantahub-devmode-agent <command> [flags]

commands:
  register   register this device with the Hub and save its credentials;
             without flags it prints a link to add the device to your account
  rename     give this device a nick (after it is claimed)
  run        connect to the Hub and answer its devmode commands through vibe-ops
  version    print the version
`

func main() {
	if len(os.Args) < 2 {
		fmt.Fprint(os.Stderr, usage)
		os.Exit(2)
	}
	var err error
	switch os.Args[1] {
	case "register":
		err = cmdRegister(os.Args[2:], os.Stdin, os.Stdout)
	case "rename":
		err = cmdRename(os.Args[2:], os.Stdout)
	case "run":
		err = cmdRun(os.Args[2:])
	case "version":
		fmt.Println(config.Version)
	default:
		fmt.Fprint(os.Stderr, usage)
		os.Exit(2)
	}
	if err != nil && !errors.Is(err, context.Canceled) {
		log.Fatalf("pantahub-devmode-agent: %v", err)
	}
}

func cmdRun(args []string) error {
	fs := flag.NewFlagSet("run", flag.ExitOnError)
	path := fs.String("config", config.DefaultPath, "config file")
	if err := fs.Parse(args); err != nil {
		return err
	}
	cfg, err := config.Load(*path)
	if err != nil {
		return err
	}
	if err := os.MkdirAll(cfg.StateDir, 0o700); err != nil {
		return err
	}
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	log.Printf("hub %s:%d, state %s, vibe-ops at %s", cfg.Hub.Host, cfg.Hub.Port, cfg.StateDir, cfg.OpsSocket)
	agent, err := run.New(cfg, hub.New(cfg.Hub, nil))
	if err != nil {
		return err
	}
	return agent.Run(ctx)
}

func cmdRegister(args []string, in *os.File, out io.Writer) error {
	fs := flag.NewFlagSet("register", flag.ExitOnError)
	path := fs.String("config", config.DefaultPath, "config file")
	token := fs.String("token", os.Getenv("PH_FACTORY_AUTOTOK"), "auto-join token (default $PH_FACTORY_AUTOTOK): the device is registered to the token's owner")
	user := fs.String("user", "", "nick or email of the account to register the device to (asks for the password; PH_PASSWORD also works); not for accounts with two-factor login, which get the link instead")
	nick := fs.String("nick", "", "name the device with this nick once it has an owner")
	noWait := fs.Bool("no-wait", false, "do not wait for the device to be claimed")
	force := fs.Bool("force", false, "replace existing credentials")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if *nick != "" {
		if err := enroll.ValidNick(*nick); err != nil {
			return err
		}
	}
	cfg, err := config.Load(*path)
	if err != nil {
		return err
	}
	req := enroll.Request{Token: *token, User: *user, Force: *force}
	if *user != "" {
		if req.Password, err = password(in, out); err != nil {
			return err
		}
	}
	w := waiter{interval: claimPollEvery, timeout: claimTimeout}
	if *noWait {
		w.interval = 0
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	return register(ctx, hub.New(cfg.Hub, nil), cfg, req, *nick, out, w)
}

const (
	claimPollEvery = 5 * time.Second
	claimTimeout   = 15 * time.Minute
)

// waiter says how long to wait for a claim; a zero interval means do not wait.
type waiter struct{ interval, timeout time.Duration }

// register runs the registration and tells the person what to do next.
func register(ctx context.Context, h *hub.Client, cfg config.Config, req enroll.Request, nick string, out io.Writer, w waiter) error {
	dir := state.Dir(cfg.StateDir)
	res, err := enroll.Register(h, dir, req)
	if err != nil {
		return err
	}
	if res.TwoFactor {
		_, _ = fmt.Fprintf(out, "%s uses two-factor login: add the device in the browser instead\n", req.User)
	}
	_, _ = fmt.Fprintf(out, "registered device %s (nick %s) on %s\ncredentials saved in %s\n", res.ID, res.Nick, cfg.Hub.Host, cfg.StateDir)
	owned := res.Owner != ""
	switch {
	case res.Challenge != "":
		showClaim(out, cfg, res)
		if w.interval > 0 {
			owned = waitForClaim(ctx, h, dir, res.ID, out, w)
		}
	case owned:
		_, _ = fmt.Fprintf(out, "owner: %s\n", res.Owner)
	}
	if nick != "" {
		setNick(h, dir, nick, owned, out)
	}
	_, _ = fmt.Fprintln(out, "start the connector with: systemctl enable --now pantahub-devmode-agent")
	return nil
}

// showClaim tells the person how to claim the device; the challenge goes to the terminal only.
func showClaim(out io.Writer, cfg config.Config, res enroll.Result) {
	if link := enroll.ClaimLink(cfg.Hub.Web, res.ID, res.Challenge); link != "" {
		_, _ = fmt.Fprintf(out, "to add it to your account, open this link and log in:\n  %s\n", link)
		return
	}
	_, _ = fmt.Fprintf(out, "nobody owns this device yet. Claim it with the device id (%s) and this challenge (shown once, not saved):\n  %s\n", res.ID, res.Challenge)
}

// setNick names the device once it has an owner; a failure is only reported,
// as the registration itself worked.
func setNick(h *hub.Client, dir state.Dir, nick string, owned bool, out io.Writer) {
	if !owned {
		_, _ = fmt.Fprintf(out, "once it is claimed, name it with: pantahub-devmode-agent rename %s\n", nick)
		return
	}
	if _, err := enroll.Rename(h, dir, nick); err != nil {
		_, _ = fmt.Fprintf(out, "could not set the nick: %v\n", err)
		return
	}
	_, _ = fmt.Fprintf(out, "nick: %s\n", nick)
}

func cmdRename(args []string, out io.Writer) error {
	fs := flag.NewFlagSet("rename", flag.ExitOnError)
	path := fs.String("config", config.DefaultPath, "config file")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if fs.NArg() != 1 {
		return errors.New("usage: pantahub-devmode-agent rename [--config <file>] <nick>")
	}
	cfg, err := config.Load(*path)
	if err != nil {
		return err
	}
	return rename(hub.New(cfg.Hub, nil), cfg, fs.Arg(0), out)
}

func rename(h *hub.Client, cfg config.Config, nick string, out io.Writer) error {
	id, err := enroll.Rename(h, state.Dir(cfg.StateDir), nick)
	if err != nil {
		return err
	}
	_, _ = fmt.Fprintf(out, "renamed device %s to %s\n", id, nick)
	return nil
}

// waitForClaim waits until the device has an owner, Ctrl-C or the timeout; it
// says whether the device is claimed.
func waitForClaim(ctx context.Context, h *hub.Client, dir state.Dir, id string, out io.Writer, w waiter) bool {
	_, _ = fmt.Fprintln(out, "waiting for the device to be claimed (Ctrl-C to stop waiting)...")
	ctx, cancel := context.WithTimeout(ctx, w.timeout)
	defer cancel()
	owner, err := enroll.WaitClaimed(ctx, h, dir, id, w.interval)
	if err != nil {
		_, _ = fmt.Fprintln(out, "stopped waiting. The device stays registered: open the link any time to claim it, and the running connector picks it up")
		return false
	}
	_, _ = fmt.Fprintf(out, "claimed: the device now belongs to %s\n", owner)
	return true
}

// password is PH_PASSWORD, or a line typed without echo.
func password(in *os.File, out io.Writer) (string, error) {
	if v := os.Getenv("PH_PASSWORD"); v != "" {
		return v, nil
	}
	fi, err := in.Stat()
	if err == nil && fi.Mode()&os.ModeCharDevice != 0 {
		_, _ = fmt.Fprint(out, "password: ")
		off := exec.Command("stty", "-echo")
		off.Stdin = in
		if err := off.Run(); err != nil {
			return "", errors.New("cannot turn the terminal echo off; set PH_PASSWORD instead")
		}
		defer func() {
			on := exec.Command("stty", "echo")
			on.Stdin = in
			_ = on.Run()
			_, _ = fmt.Fprintln(out)
		}()
	}
	line, err := bufio.NewReader(in).ReadString('\n')
	if err != nil && line == "" {
		return "", errors.New("no password given")
	}
	return strings.TrimRight(line, "\r\n"), nil
}
