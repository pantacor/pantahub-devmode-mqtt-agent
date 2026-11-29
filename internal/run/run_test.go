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

package run

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/pantacor/pantahub-devmode-mqtt-agent/internal/config"
	"github.com/pantacor/pantahub-devmode-mqtt-agent/internal/hub"
	"github.com/pantacor/pantahub-devmode-mqtt-agent/internal/state"
	"github.com/pantacor/pantahub-devmode-mqtt-agent/internal/sysmeta"
	"github.com/pantacor/pantahub-devmode-mqtt-agent/internal/vibeops/vibeopstest"
)

func TestMetaPatch(t *testing.T) {
	cur := map[string]any{"pantavisor.revision": "1.2", "sysinfo": map[string]any{"uptime": 5}}
	first := MetaPatch(nil, cur)
	var m map[string]any
	if err := json.Unmarshal(first, &m); err != nil {
		t.Fatal(err)
	}
	// the first patch also clears a devmode marker an earlier run left behind
	if v, ok := m["pantavisor.devmode"]; !ok || v != nil || m["pantavisor.revision"] != "1.2" {
		t.Fatalf("first patch %s", first)
	}
	if p := MetaPatch(cur, cur); p != nil {
		t.Fatalf("nothing changed, got %s", p)
	}
	next := map[string]any{"pantavisor.revision": "1.2", "pantavisor.devmode": "devmode/system", "sysinfo": map[string]any{"uptime": 5}}
	m = nil
	if err := json.Unmarshal(MetaPatch(cur, next), &m); err != nil || m["pantavisor.devmode"] != "devmode/system" || len(m) != 1 {
		t.Fatalf("on: %v %v", m, err)
	}
	// leaving devmode unsets the key on the Hub
	m = nil
	if err := json.Unmarshal(MetaPatch(next, cur), &m); err != nil {
		t.Fatal(err)
	}
	if v, ok := m["pantavisor.devmode"]; !ok || v != nil {
		t.Fatalf("off: %v", m)
	}
}

func TestAgentMetaTellsTheHubItIsAnMQTTAgent(t *testing.T) {
	m := AgentMeta(map[string]any{"kind": "image", "name": "poky"})
	if m["pantavisor.sdk.mode"] != "mqtt" || m["pantavisor.sdk.version"] == "" {
		t.Fatalf("%v", m)
	}
	var sdk map[string]any
	if err := json.Unmarshal([]byte(m["pantavisor.sdk.sdk"].(string)), &sdk); err != nil || sdk["kind"] != "image" {
		t.Fatalf("sdk key %v %v", m["pantavisor.sdk.sdk"], err)
	}
}

func TestBackoff(t *testing.T) {
	if Backoff(1) != backoffBase || Backoff(2) != 2*backoffBase || Backoff(100) != backoffMax {
		t.Fatalf("%v %v %v", Backoff(1), Backoff(2), Backoff(100))
	}
}

func TestWaitForCredsServesLocallyUntilRegistered(t *testing.T) {
	dir := state.Dir(t.TempDir())
	var mu sync.Mutex
	var lines []string
	a := &Agent{dir: dir, credsEvery: 5 * time.Millisecond, logf: func(f string, v ...any) {
		mu.Lock()
		defer mu.Unlock()
		lines = append(lines, fmt.Sprintf(f, v...))
	}}
	// ending the wait without credentials is not an error of the agent
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Millisecond)
	defer cancel()
	if _, ok := a.waitForCreds(ctx); ok {
		t.Fatal("no credentials were saved")
	}
	// credentials that appear later are picked up without a restart
	go func() {
		time.Sleep(30 * time.Millisecond)
		_ = dir.StoreCreds(state.Creds{Prn: "prn:::devices:/abc", Secret: "s"})
	}()
	creds, ok := a.waitForCreds(context.Background())
	if !ok || creds.Prn != "prn:::devices:/abc" {
		t.Fatalf("creds %v %v", creds, ok)
	}
	// credentials that are already there return at once
	if _, ok := a.waitForCreds(context.Background()); !ok {
		t.Fatal("saved credentials not found")
	}
	mu.Lock()
	defer mu.Unlock()
	notRegistered := 0
	for _, l := range lines {
		if len(l) > 14 && l[:14] == "not registered" {
			notRegistered++
		}
	}
	if notRegistered != 2 {
		t.Fatalf("the not-registered line is logged once per wait: %q", lines)
	}
}

func facts(procs uint64, free uint64, now int64) map[string]any {
	return map[string]any{
		"pantavisor.arch": "x86_64/64/EL",
		"time":            map[string]any{"timeval": map[string]any{"tv_sec": now}},
		"sysinfo":         map[string]any{"uptime": json.Number("10.00"), "procs": procs, "totalram": uint64(8)},
		"storage":         map[string]any{"free": free, "real_free": free, "reserved": uint64(0), "total": uint64(100000)},
	}
}

func keys(t *testing.T, patch []byte) map[string]any {
	t.Helper()
	var m map[string]any
	if err := json.Unmarshal(patch, &m); err != nil {
		t.Fatalf("%s: %v", patch, err)
	}
	return m
}

func TestPlanMetaSendsEverythingFirst(t *testing.T) {
	patch, sent := PlanMeta(nil, facts(100, 50000, 1), false)
	m := keys(t, patch)
	for _, k := range []string{"pantavisor.arch", "time", "sysinfo", "storage"} {
		if _, ok := m[k]; !ok {
			t.Errorf("%s missing from %s", k, patch)
		}
	}
	if sent["sysinfo"] == nil {
		t.Fatal("sent is what the Hub holds")
	}
}

func TestPlanMetaHoldsBackSmallMoves(t *testing.T) {
	_, last := PlanMeta(nil, facts(100, 50000, 1), false)
	// procs moved 5% and free 0.2%: not worth a send, and time alone is not either
	if patch, _ := PlanMeta(last, facts(105, 50100, 2), false); patch != nil {
		t.Fatalf("sent %s", patch)
	}
	// a big move in procs sends sysinfo whole, with time, and nothing else
	patch, sent := PlanMeta(last, facts(150, 50100, 3), false)
	m := keys(t, patch)
	if len(m) != 2 || m["sysinfo"] == nil || m["time"] == nil {
		t.Fatalf("%s", patch)
	}
	if got := sent["storage"].(map[string]any)["free"]; got != uint64(50000) {
		t.Fatalf("a held back key keeps the value the Hub has: %v", got)
	}
}

func TestPlanMetaHeartbeat(t *testing.T) {
	_, last := PlanMeta(nil, facts(100, 50000, 1), false)
	patch, _ := PlanMeta(last, facts(101, 50001, 9), true)
	m := keys(t, patch)
	if len(m) != 3 || m["time"] == nil || m["sysinfo"] == nil || m["storage"] == nil {
		t.Fatalf("%s", patch)
	}
}

func TestPlanMetaNullsKeysThatWentAway(t *testing.T) {
	_, last := PlanMeta(nil, facts(100, 50000, 1), false)
	cur := facts(100, 50000, 2)
	delete(cur, "pantavisor.arch")
	patch, _ := PlanMeta(last, cur, false)
	if m := keys(t, patch); m["pantavisor.arch"] != nil || len(m) != 2 {
		t.Fatalf("%s", patch)
	}
}

func agent(t *testing.T, socket string, upload bool) *Agent {
	t.Helper()
	cfg := config.Config{Hub: config.Hub{Host: "hub.test", Port: 443}, StateDir: t.TempDir(), OpsSocket: socket, Logs: config.Logs{Upload: upload}}
	a, err := New(cfg, hub.New(cfg.Hub, nil))
	if err != nil {
		t.Fatal(err)
	}
	a.logf = t.Logf
	t.Cleanup(a.conn.Close)
	return a
}

func TestLogUploadFollowsTheConfig(t *testing.T) {
	if agent(t, t.TempDir()+"/none.sock", false).logPusher() != nil {
		t.Fatal("upload turned off in the config")
	}
	if p := agent(t, t.TempDir()+"/none.sock", true).logPusher(); p == nil || p.Logs == nil {
		t.Fatalf("pusher %+v", p)
	}
}

func TestDeviceMetaWhileDevmodeOpsIsAway(t *testing.T) {
	s := vibeopstest.New(t)
	d := vibeopstest.NewDevice(s)
	d.Active = true
	a := agent(t, s.Socket, true)
	a.static = map[string]any{}
	// no system facts of the host
	fails := func() error { return errors.New("not read in tests") }
	a.sys = &sysmeta.Reader{
		Uname: func() (sysmeta.Uname, error) { return sysmeta.Uname{}, fails() }, Sysinfo: func() (sysmeta.Sysinfo, error) { return sysmeta.Sysinfo{}, fails() },
		Now: func() (int64, int64, error) { return 0, 0, fails() }, Statfs: func(string) (sysmeta.Statfs, error) { return sysmeta.Statfs{}, fails() },
		Interfaces: func() ([]sysmeta.Iface, error) { return nil, fails() },
	}
	m := a.metaNow(true)
	if m["pantavisor.devmode.allowed"] != "1" || m["pantavisor.devmode"] != "devmode/system" || m["pantavisor.revision"] != "1.2" || m["pantavisor.sdk.agent"] != "pantahub-devmode-agent" {
		t.Fatalf("up: %v", m)
	}
	s.Stop()
	a.desc.at = time.Now().Add(-describeEvery)
	m = a.metaNow(false)
	if m["pantavisor.devmode.allowed"] != "0" || m["pantavisor.revision"] != "1.2" {
		t.Fatalf("away: the last answer is kept, devmode not allowed: %v", m)
	}
	s.Start(t)
	if m = a.metaNow(false); m["pantavisor.devmode.allowed"] != "1" {
		t.Fatalf("back: asked again at once: %v", m)
	}
}

func TestStartRemovesLeftoverObjects(t *testing.T) {
	dir := t.TempDir()
	left := dir + "/tmp/staging-1"
	if err := os.MkdirAll(left, 0o700); err != nil {
		t.Fatal(err)
	}
	cfg := config.Config{Hub: config.Hub{Host: "hub.test", Port: 443}, StateDir: dir, OpsSocket: t.TempDir() + "/none.sock"}
	if _, err := New(cfg, hub.New(cfg.Hub, nil)); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(left); err == nil {
		t.Fatal("a leftover download is still there")
	}
}

func TestInstructionsOnlySentWhenChanged(t *testing.T) {
	a := map[string]any{"pantavisor.sdk.instructions": "x"}
	if p := MetaPatch(a, map[string]any{"pantavisor.sdk.instructions": "x"}); p != nil {
		t.Fatalf("unchanged: %s", p)
	}
	if p := MetaPatch(a, map[string]any{}); !strings.Contains(string(p), `"pantavisor.sdk.instructions":null`) {
		t.Fatalf("removed: %s", p)
	}
}
