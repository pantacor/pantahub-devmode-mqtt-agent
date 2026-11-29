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

package enroll

import (
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"

	"github.com/pantacor/pantahub-devmode-mqtt-agent/internal/config"
	"github.com/pantacor/pantahub-devmode-mqtt-agent/internal/hub"
	"github.com/pantacor/pantahub-devmode-mqtt-agent/internal/state"
)

// fakeHub answers the registration calls and remembers how they came in.
type fakeHub struct {
	autoToken, bearer string
	trails            []string
}

func newHub(t *testing.T) (*hub.Client, *fakeHub) {
	t.Helper()
	f := &fakeHub{}
	mux := http.NewServeMux()
	mux.HandleFunc("/auth/login", func(w http.ResponseWriter, r *http.Request) {
		var b map[string]string
		_ = json.NewDecoder(r.Body).Decode(&b)
		if b["password"] != "right" && b["password"] != "devsecret" {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		_, _ = w.Write([]byte(`{"token":"tok"}`))
	})
	mux.HandleFunc("/devices/", func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodGet {
			_, _ = w.Write([]byte(`{"owner":"alice"}`))
			return
		}
		f.autoToken = r.Header.Get("Pantahub-Devices-Auto-Token-V1")
		f.bearer = r.Header.Get("Authorization")
		reg := map[string]string{"id": "dev1", "prn": "prn:::devices:/dev1", "secret": "devsecret", "nick": "happy-cat"}
		if f.autoToken == "" && f.bearer == "" {
			reg["challenge"] = "secret-words"
		} else {
			reg["owner"] = "alice"
		}
		_ = json.NewEncoder(w).Encode(reg)
	})
	mux.HandleFunc("/trails/", func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodPost {
			b, _ := io.ReadAll(r.Body)
			f.trails = append(f.trails, string(b))
			return
		}
		out := "[]"
		if len(f.trails) > 0 {
			out = `[{"id":"x"}]`
		}
		_, _ = w.Write([]byte(out))
	})
	srv := httptest.NewTLSServer(mux)
	t.Cleanup(srv.Close)
	pool := x509.NewCertPool()
	pool.AddCert(srv.Certificate())
	host, port, _ := net.SplitHostPort(srv.Listener.Addr().String())
	p, _ := strconv.Atoi(port)
	return hub.New(config.Hub{Host: host, Port: p}, &tls.Config{RootCAs: pool, MinVersion: tls.VersionTLS12}), f
}

func TestRegisterWithToken(t *testing.T) {
	h, f := newHub(t)
	dir := state.Dir(filepath.Join(t.TempDir(), "state"))
	res, err := Register(h, dir, Request{Token: "join-me"})
	if err != nil || res.Owner != "alice" || res.Challenge != "" {
		t.Fatalf("%+v %v", res, err)
	}
	if f.autoToken != "join-me" {
		t.Fatalf("token header %q", f.autoToken)
	}
	checkFiles(t, dir)
}

func TestRegisterAsUser(t *testing.T) {
	h, f := newHub(t)
	dir := state.Dir(filepath.Join(t.TempDir(), "state"))
	if _, err := Register(h, dir, Request{User: "alice", Password: "wrong"}); err == nil {
		t.Fatal("a wrong password registered a device")
	}
	if _, err := Register(h, dir, Request{User: "alice", Password: "right"}); err != nil {
		t.Fatal(err)
	}
	if f.bearer != "Bearer tok" {
		t.Fatalf("bearer %q", f.bearer)
	}
	checkFiles(t, dir)
}

func TestRegisterAnonymousGivesChallengeOnce(t *testing.T) {
	h, _ := newHub(t)
	dir := state.Dir(filepath.Join(t.TempDir(), "state"))
	res, err := Register(h, dir, Request{})
	if err != nil || res.Challenge != "secret-words" || res.Nick != "happy-cat" {
		t.Fatalf("%+v %v", res, err)
	}
	checkFiles(t, dir)
	// the challenge is for the terminal only, never on disk
	entries, _ := os.ReadDir(string(dir))
	for _, e := range entries {
		if b, _ := os.ReadFile(dir.Path(e.Name())); strings.Contains(string(b), "secret-words") {
			t.Fatalf("challenge saved in %s", e.Name())
		}
	}
}

func TestRegisterRefusesToOverwrite(t *testing.T) {
	h, _ := newHub(t)
	dir := state.Dir(filepath.Join(t.TempDir(), "state"))
	if _, err := Register(h, dir, Request{Token: "t"}); err != nil {
		t.Fatal(err)
	}
	if _, err := Register(h, dir, Request{Token: "t"}); !errors.Is(err, ErrRegistered) {
		t.Fatalf("second register: %v", err)
	}
	if _, err := Register(h, dir, Request{Token: "t", Force: true}); err != nil {
		t.Fatalf("with force: %v", err)
	}
}

func TestRegisterTokenAndUserTogether(t *testing.T) {
	h, _ := newHub(t)
	if _, err := Register(h, state.Dir(t.TempDir()), Request{Token: "t", User: "u"}); err == nil {
		t.Fatal("token and user accepted together")
	}
}

func checkFiles(t *testing.T, dir state.Dir) {
	t.Helper()
	if fi, err := os.Stat(string(dir)); err != nil || fi.Mode().Perm() != 0o700 {
		t.Fatalf("state dir: %v %v", fi, err)
	}
	if fi, err := os.Stat(dir.Path(state.CredsFile)); err != nil || fi.Mode().Perm() != 0o600 {
		t.Fatalf("credentials file: %v %v", fi, err)
	}
	if c, ok := dir.LoadCreds(); !ok || c.Prn != "prn:::devices:/dev1" || c.Secret != "devsecret" {
		t.Fatalf("creds %+v %v", c, ok)
	}
}
