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

package hub

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strconv"
	"testing"

	"github.com/pantacor/pantahub-devmode-mqtt-agent/internal/config"
	"github.com/pantacor/pantahub-devmode-mqtt-agent/internal/state"
)

func TestLoginAndBaseline(t *testing.T) {
	var posted []string
	mux := http.NewServeMux()
	mux.HandleFunc("/auth/login", func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("User-Agent") == "" {
			w.WriteHeader(http.StatusForbidden)
			return
		}
		_, _ = w.Write([]byte(`{"token":"tok"}`))
	})
	mux.HandleFunc("/trails/", func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer tok" {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		if r.Method == http.MethodPost {
			b, _ := io.ReadAll(r.Body)
			posted = append(posted, string(b))
			return
		}
		if len(posted) == 0 {
			_, _ = w.Write([]byte("[]"))
		} else {
			_, _ = w.Write([]byte(`[{}]`))
		}
	})
	var logs []string
	logAnswer := http.StatusOK
	mux.HandleFunc("/logs/", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost || r.Header.Get("Authorization") != "Bearer tok" || r.Header.Get("Content-Type") != "application/json" {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		b, _ := io.ReadAll(r.Body)
		logs = append(logs, string(b))
		w.WriteHeader(logAnswer)
	})
	srv := httptest.NewTLSServer(mux)
	defer srv.Close()
	pool := x509.NewCertPool()
	pool.AddCert(srv.Certificate())
	host, port, _ := net.SplitHostPort(srv.Listener.Addr().String())
	p, _ := strconv.Atoi(port)
	c := New(config.Hub{Host: host, Port: p}, &tls.Config{RootCAs: pool, MinVersion: tls.VersionTLS12})

	if err := c.Login(); err == nil {
		t.Fatal("login without credentials")
	}
	c.Creds = state.Creds{Prn: "prn:::devices:/d", Secret: "s"}
	if err := c.Login(); err != nil {
		t.Fatal(err)
	}
	if ok, err := c.EnsureTrail([]byte(`{"#spec":"x"}`)); err != nil || !ok {
		t.Fatalf("first: %v %v", ok, err)
	}
	if ok, err := c.EnsureTrail([]byte(`{"#spec":"x"}`)); err != nil || ok {
		t.Fatalf("second must not post again: %v %v", ok, err)
	}
	if len(posted) != 1 || posted[0] != `{"#spec":"x"}` {
		t.Fatalf("posted %v", posted)
	}
	if err := c.PostLogs(context.Background(), []byte(`[{"msg":"m"}]`)); err != nil || len(logs) != 1 || logs[0] != `[{"msg":"m"}]` {
		t.Fatalf("logs %v %v", logs, err)
	}
	logAnswer = http.StatusBadRequest
	var he *HTTPError
	if err := c.PostLogs(context.Background(), []byte(`[]`)); !errors.As(err, &he) || he.Code != 400 || !errors.Is(err, ErrUnexpected) {
		t.Fatalf("refused logs %v", err)
	}
	if _, known := c.Now(); !known {
		t.Fatal("the Hub clock should be known after an answer")
	}
}

func TestLoginUserTwoFactor(t *testing.T) {
	mux := http.NewServeMux()
	mux.HandleFunc("/auth/login", func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte(`{"mfa_required":true,"mfa_token":"m","methods":["totp"]}`))
	})
	srv := httptest.NewTLSServer(mux)
	defer srv.Close()
	pool := x509.NewCertPool()
	pool.AddCert(srv.Certificate())
	host, port, _ := net.SplitHostPort(srv.Listener.Addr().String())
	p, _ := strconv.Atoi(port)
	c := New(config.Hub{Host: host, Port: p}, &tls.Config{RootCAs: pool, MinVersion: tls.VersionTLS12})
	if _, err := c.LoginUser("alice", "pw"); !errors.Is(err, ErrTwoFactor) {
		t.Fatalf("got %v", err)
	}
}
