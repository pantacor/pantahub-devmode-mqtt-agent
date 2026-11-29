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

	"github.com/pantacor/pantahub-devmode-mqtt-agent/internal/config"
	"github.com/pantacor/pantahub-devmode-mqtt-agent/internal/enroll"
	"github.com/pantacor/pantahub-devmode-mqtt-agent/internal/hub"
	"github.com/pantacor/pantahub-devmode-mqtt-agent/internal/run"
	"github.com/pantacor/pantahub-devmode-mqtt-agent/internal/state"
)

const usage = `usage: pantahub-devmode-agent <command> [flags]

commands:
  register   register this device with the Hub and save its credentials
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
	user := fs.String("user", "", "nick or email of the account to register the device to (asks for the password; PH_PASSWORD also works)")
	force := fs.Bool("force", false, "replace existing credentials")
	if err := fs.Parse(args); err != nil {
		return err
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
	return register(hub.New(cfg.Hub, nil), cfg, req, out)
}

// register runs the registration and tells the person what to do next.
func register(h *hub.Client, cfg config.Config, req enroll.Request, out io.Writer) error {
	res, err := enroll.Register(h, state.Dir(cfg.StateDir), req)
	if err != nil {
		return err
	}
	_, _ = fmt.Fprintf(out, "registered device %s (nick %s) on %s\ncredentials saved in %s\n", res.ID, res.Nick, cfg.Hub.Host, cfg.StateDir)
	if res.Challenge != "" {
		_, _ = fmt.Fprintf(out, "nobody owns this device yet. Claim it with the device id and this challenge (shown once, not saved):\n  %s\n", res.Challenge)
	} else if res.Owner != "" {
		_, _ = fmt.Fprintf(out, "owner: %s\n", res.Owner)
	}
	_, _ = fmt.Fprintln(out, "start the connector with: systemctl enable --now pantahub-devmode-agent")
	return nil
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
