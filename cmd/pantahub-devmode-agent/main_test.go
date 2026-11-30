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

package main

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/pantacor/pantahub-devmode-mqtt-agent/internal/config"
	"github.com/pantacor/pantahub-devmode-mqtt-agent/internal/enroll"
	"github.com/pantacor/pantahub-devmode-mqtt-agent/internal/hub"
)

// testHub is a Hub for an unowned device; the device gets an owner after
// ownerAfter reads, and the user "mfa-user" needs two-factor login.
func testHub(t *testing.T, ownerAfter int) (*hub.Client, config.Config) {
	h, cfg, _ := testHubNick(t, ownerAfter)
	return h, cfg
}

// nickCalls records the PATCH requests the Hub got.
type nickCalls struct{ calls []string }

// testHubNick is testHub that also takes PATCH /devices/<id>: it answers 403
// while the device has no owner, 400 for the nick "taken" and 200 otherwise.
func testHubNick(t *testing.T, ownerAfter int) (*hub.Client, config.Config, *nickCalls) {
	t.Helper()
	reads := 0
	nc := &nickCalls{}
	mux := http.NewServeMux()
	mux.HandleFunc("/auth/login", func(w http.ResponseWriter, r *http.Request) {
		body := make([]byte, 512)
		n, _ := r.Body.Read(body)
		if strings.Contains(string(body[:n]), "mfa-user") {
			_, _ = w.Write([]byte(`{"mfa_required":true}`))
			return
		}
		_, _ = w.Write([]byte(`{"token":"tok"}`))
	})
	mux.HandleFunc("/devices/", func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodGet {
			if reads++; reads <= ownerAfter {
				_, _ = w.Write([]byte(`{"owner":""}`))
				return
			}
			_, _ = w.Write([]byte(`{"owner":"alice"}`))
			return
		}
		if r.Method == http.MethodPatch {
			b, _ := io.ReadAll(r.Body)
			nc.calls = append(nc.calls, r.URL.Path+" "+r.Header.Get("Authorization")+" "+string(b))
			switch {
			case reads < ownerAfter:
				w.WriteHeader(http.StatusForbidden)
			case strings.Contains(string(b), "taken"):
				w.WriteHeader(http.StatusBadRequest)
				_, _ = w.Write([]byte("nick already used by this owner\n"))
			default:
				_, _ = w.Write([]byte(`{"id":"dev1"}`))
			}
			return
		}
		_, _ = w.Write([]byte(`{"id":"dev1","prn":"prn:::devices:/dev1","secret":"s","nick":"happy-cat","challenge":"sec ret"}`))
	})
	srv := httptest.NewTLSServer(mux)
	t.Cleanup(srv.Close)
	pool := x509.NewCertPool()
	pool.AddCert(srv.Certificate())
	host, port, _ := net.SplitHostPort(srv.Listener.Addr().String())
	p, _ := strconv.Atoi(port)
	cfg := config.Config{Hub: config.Hub{Host: host, Port: p, Web: "https://hub.example"}, StateDir: filepath.Join(t.TempDir(), "state")}
	return hub.New(cfg.Hub, &tls.Config{RootCAs: pool, MinVersion: tls.VersionTLS12}), cfg, nc
}

func TestRegisterPrintsTheClaimLinkAndWaits(t *testing.T) {
	h, cfg := testHub(t, 2)
	var out bytes.Buffer
	w := waiter{interval: time.Millisecond, timeout: 5 * time.Second}
	if err := register(context.Background(), h, cfg, enroll.Request{}, "", &out, w); err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{
		"registered device dev1 (nick happy-cat) on ",
		"to add it to your account, open this link and log in:\n  https://hub.example/claim?id=dev1&challenge=sec+ret\n",
		"claimed: the device now belongs to alice\n",
		"start the connector with: systemctl enable --now pantahub-devmode-agent\n",
	} {
		if !strings.Contains(out.String(), want) {
			t.Fatalf("missing %q in:\n%s", want, out.String())
		}
	}
	assertChallengeNotSaved(t, cfg.StateDir)
}

func TestRegisterNoWaitAndUnknownWebApp(t *testing.T) {
	h, cfg := testHub(t, 1<<30)
	cfg.Hub.Web = ""
	var out bytes.Buffer
	if err := register(context.Background(), h, cfg, enroll.Request{}, "", &out, waiter{}); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(out.String(), "device id (dev1) and this challenge") || !strings.Contains(out.String(), "sec ret") || strings.Contains(out.String(), "waiting") {
		t.Fatalf("output:\n%s", out.String())
	}
}

func TestRegisterStopsWaitingAtTheTimeout(t *testing.T) {
	h, cfg := testHub(t, 1<<30)
	var out bytes.Buffer
	w := waiter{interval: time.Millisecond, timeout: 30 * time.Millisecond}
	if err := register(context.Background(), h, cfg, enroll.Request{}, "", &out, w); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(out.String(), "The device stays registered") || !strings.Contains(out.String(), "systemctl enable --now") {
		t.Fatalf("output:\n%s", out.String())
	}
}

func TestRegisterTwoFactorUserGetsTheLink(t *testing.T) {
	h, cfg := testHub(t, 0)
	var out bytes.Buffer
	w := waiter{interval: time.Millisecond, timeout: 5 * time.Second}
	if err := register(context.Background(), h, cfg, enroll.Request{User: "mfa-user", Password: "x"}, "", &out, w); err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{"mfa-user uses two-factor login: add the device in the browser instead\n", "https://hub.example/claim?", "claimed: the device now belongs to alice"} {
		if !strings.Contains(out.String(), want) {
			t.Fatalf("missing %q in:\n%s", want, out.String())
		}
	}
}

func assertChallengeNotSaved(t *testing.T, dir string) {
	t.Helper()
	entries, _ := os.ReadDir(dir)
	for _, e := range entries {
		if b, _ := os.ReadFile(filepath.Join(dir, e.Name())); strings.Contains(string(b), "sec ret") {
			t.Fatalf("challenge saved in %s", e.Name())
		}
	}
}

func TestRegisterNickRenamesAfterTheClaim(t *testing.T) {
	h, cfg, nc := testHubNick(t, 1)
	var out bytes.Buffer
	w := waiter{interval: time.Millisecond, timeout: 5 * time.Second}
	if err := register(context.Background(), h, cfg, enroll.Request{}, "qemu-yocto-vibe", &out, w); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(out.String(), "claimed: the device now belongs to alice\nnick: qemu-yocto-vibe\n") {
		t.Fatalf("output:\n%s", out.String())
	}
	if len(nc.calls) != 1 || nc.calls[0] != `/devices/dev1 Bearer tok {"nick":"qemu-yocto-vibe"}` {
		t.Fatalf("calls: %q", nc.calls)
	}
}

func TestRegisterNickNoWaitPrintsTheHint(t *testing.T) {
	h, cfg, nc := testHubNick(t, 1<<30)
	var out bytes.Buffer
	if err := register(context.Background(), h, cfg, enroll.Request{}, "my-box", &out, waiter{}); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(out.String(), "once it is claimed, name it with: pantahub-devmode-agent rename my-box\n") || len(nc.calls) != 0 {
		t.Fatalf("output:\n%s\ncalls: %q", out.String(), nc.calls)
	}
}

func TestRegisterNickFailureDoesNotFailTheRegistration(t *testing.T) {
	h, cfg, _ := testHubNick(t, 0)
	var out bytes.Buffer
	w := waiter{interval: time.Millisecond, timeout: 5 * time.Second}
	if err := register(context.Background(), h, cfg, enroll.Request{}, "taken", &out, w); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(out.String(), "could not set the nick: the Hub refused the nick: nick already used by this owner\n") {
		t.Fatalf("output:\n%s", out.String())
	}
}

func TestRenameOnAnUnclaimedDevice(t *testing.T) {
	h, cfg, _ := testHubNick(t, 1<<30)
	if err := register(context.Background(), h, cfg, enroll.Request{}, "", io.Discard, waiter{}); err != nil {
		t.Fatal(err)
	}
	err := rename(h, cfg, "my-box", io.Discard)
	if err == nil || err.Error() != "the device has no owner yet: claim it first" {
		t.Fatalf("err: %v", err)
	}
}

func TestRenameNotRegistered(t *testing.T) {
	h, cfg, _ := testHubNick(t, 0)
	err := rename(h, cfg, "my-box", io.Discard)
	if err == nil || !strings.Contains(err.Error(), "this device is not registered; run pantahub-devmode-agent register first") {
		t.Fatalf("err: %v", err)
	}
}

func TestRenameClaimedDevice(t *testing.T) {
	h, cfg, nc := testHubNick(t, 0)
	if err := register(context.Background(), h, cfg, enroll.Request{}, "", io.Discard, waiter{}); err != nil {
		t.Fatal(err)
	}
	var out bytes.Buffer
	if err := rename(h, cfg, "my-box", &out); err != nil {
		t.Fatal(err)
	}
	if out.String() != "renamed device dev1 to my-box\n" || len(nc.calls) != 1 {
		t.Fatalf("output %q calls %q", out.String(), nc.calls)
	}
}

func TestInvalidNickIsRejectedBeforeAnyHubCall(t *testing.T) {
	h, cfg, nc := testHubNick(t, 0)
	err := rename(h, cfg, "bad nick!", io.Discard)
	if err == nil || !strings.Contains(err.Error(), "invalid nick") {
		t.Fatalf("err: %v", err)
	}
	err = cmdRegister([]string{"--nick", "bad/nick", "--config", filepath.Join(t.TempDir(), "none.json")}, os.Stdin, io.Discard)
	if err == nil || !strings.Contains(err.Error(), "invalid nick") {
		t.Fatalf("register err: %v", err)
	}
	if len(nc.calls) != 0 {
		t.Fatalf("calls: %q", nc.calls)
	}
}
