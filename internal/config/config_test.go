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

package config

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func write(t *testing.T, body string) string {
	t.Helper()
	p := filepath.Join(t.TempDir(), "config.json")
	if err := os.WriteFile(p, []byte(body), 0o600); err != nil {
		t.Fatal(err)
	}
	return p
}

func TestLoadDefaults(t *testing.T) {
	c, err := Load(write(t, `{"hub":{"host":"hub.example"}}`))
	if err != nil {
		t.Fatal(err)
	}
	if c.Hub.Host != "hub.example" || c.Hub.Port != 443 || c.StateDir != "/var/lib/pantahub-devmode-agent" || c.OpsSocket != "/run/vibe-ops.sock" || !c.Logs.Upload {
		t.Fatalf("%+v", c)
	}
}

func TestLoadIgnoresTheKeysDevmodeOpsOwns(t *testing.T) {
	c, err := Load(write(t, `{"devmode":{"allowed":true,"dirs":["/etc"]},"services":{"manager":"busybox"},"hooks":{"begin":"x"},"socket":"-","devmode_ops":{"socket":"/run/x.sock"}}`))
	if err != nil || c.OpsSocket != "/run/x.sock" {
		t.Fatalf("%+v %v", c, err)
	}
}

func TestLoadRefusesRelativePaths(t *testing.T) {
	for _, body := range []string{`{"state_dir":"var/lib/a"}`, `{"devmode_ops":{"socket":"ops.sock"}}`, `{"vibe_ops":{"socket":"ops.sock"}}`} {
		if _, err := Load(write(t, body)); err == nil || !strings.Contains(err.Error(), "absolute") {
			t.Errorf("%s: %v", body, err)
		}
	}
}

func TestLoadLogsUpload(t *testing.T) {
	for body, want := range map[string]bool{`{}`: true, `{"logs":{}}`: true, `{"logs":{"upload":true}}`: true, `{"logs":{"upload":false}}`: false} {
		c, err := Load(write(t, body))
		if err != nil || c.Logs.Upload != want {
			t.Fatalf("%s: upload %v %v", body, c.Logs.Upload, err)
		}
	}
}

func TestLoadSocketKeys(t *testing.T) {
	for body, want := range map[string]string{
		`{"vibe_ops":{"socket":"/run/new.sock"}}`:                                        "/run/new.sock",
		`{"devmode_ops":{"socket":"/run/old.sock"}}`:                                     "/run/old.sock",
		`{"vibe_ops":{"socket":"/run/new.sock"},"devmode_ops":{"socket":"/run/o.sock"}}`: "/run/new.sock",
	} {
		c, err := Load(write(t, body))
		if err != nil || c.OpsSocket != want {
			t.Errorf("%s: got %q, %v; want %q", body, c.OpsSocket, err, want)
		}
	}
}

func TestLoadWebApp(t *testing.T) {
	for host, want := range map[string]string{
		"api.pantahub.com":       "https://hub.pantacor.com",
		"api.stage.pantahub.com": "https://hub.stage.pantahub.com",
		"hub.example":            "",
	} {
		c, err := Load(write(t, `{"hub":{"host":"`+host+`"}}`))
		if err != nil || c.Hub.Web != want {
			t.Fatalf("%s: %q %v", host, c.Hub.Web, err)
		}
	}
	c, err := Load(write(t, `{"hub":{"host":"api.pantahub.com","web":"https://web.example/"}}`))
	if err != nil || c.Hub.Web != "https://web.example" {
		t.Fatalf("override: %q %v", c.Hub.Web, err)
	}
	if c, _ = Load(write(t, `{}`)); c.Hub.Web != "https://hub.pantacor.com" {
		t.Fatalf("default host: %q", c.Hub.Web)
	}
}
