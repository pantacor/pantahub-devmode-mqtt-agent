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

// Package config reads the connector's config file.
package config

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"

	"github.com/pantacor/pantahub-devmode-mqtt-agent/internal/vibeops"
)

// DefaultPath is where the image keeps the connector's config.
const DefaultPath = "/etc/pantahub-devmode-agent/config.json"

// Self is the connector's own service, as systemd and init scripts name it;
// the Hub may not stop it.
var Self = []string{"pantahub-devmode-agent.service", "pantahub-devmode-agent"}

// Version is the connector version, set at link time.
var Version = "dev"

// UserAgent is sent on every REST request; the Hub refuses requests without one.
func UserAgent() string { return "pantahub-devmode-agent/" + Version }

// Hub says where the Hub is.
type Hub struct {
	Host string
	Port int
	// Web is the base URL of the Pantahub web app; empty when unknown.
	Web string
}

// webApps maps the API hosts we know to their web app.
var webApps = map[string]string{
	"api.pantahub.com":       "https://hub.pantacor.com",
	"api.stage.pantahub.com": "https://hub.stage.pantahub.com",
}

// Config is the whole config file.
type Config struct {
	Hub Hub
	// StateDir keeps the credentials and the connector's files; it must be
	// on persistent storage, outside the devmode folders.
	StateDir string
	// OpsSocket is vibe-ops' socket.
	OpsSocket string
	Logs      Logs
}

// Logs is what the connector does with the logs.
type Logs struct {
	// Upload sends the device's log to the Hub, as Pantavisor sends its
	// logs. On unless the config turns it off.
	Upload bool
}

type file struct {
	Hub struct {
		Host string `json:"host"`
		Port int    `json:"port"`
		Web  string `json:"web"`
	} `json:"hub"`
	StateDir string `json:"state_dir"`
	VibeOps  struct {
		Socket string `json:"socket"`
	} `json:"vibe_ops"`
	// OldDevmodeOps is the key of earlier versions, read when vibe_ops is not set.
	OldDevmodeOps struct {
		Socket string `json:"socket"`
	} `json:"devmode_ops"`
	Logs struct {
		Upload *bool `json:"upload"`
	} `json:"logs"`
}

// Load reads and validates the config file. Keys of earlier versions that
// vibe-ops now owns (devmode, services, hooks, socket) are ignored.
func Load(path string) (Config, error) {
	data, err := os.ReadFile(path) //nolint:gosec // G304: the operator's config
	if err != nil {
		return Config{}, err
	}
	var f file
	if err := json.Unmarshal(data, &f); err != nil {
		return Config{}, fmt.Errorf("%s: %w", path, err)
	}
	c := Config{Hub: Hub{Host: "api.pantahub.com", Port: 443}, StateDir: f.StateDir, OpsSocket: f.VibeOps.Socket}
	if c.OpsSocket == "" {
		c.OpsSocket = f.OldDevmodeOps.Socket
	}
	if f.Hub.Host != "" {
		c.Hub.Host = f.Hub.Host
	}
	c.Hub.Web = strings.TrimRight(f.Hub.Web, "/")
	if c.Hub.Web == "" {
		c.Hub.Web = webApps[c.Hub.Host]
	}
	if f.Hub.Port > 0 && f.Hub.Port <= 65535 {
		c.Hub.Port = f.Hub.Port
	}
	if c.StateDir == "" {
		c.StateDir = "/var/lib/pantahub-devmode-agent"
	}
	if c.OpsSocket == "" {
		c.OpsSocket = vibeops.DefaultSocket
	}
	c.Logs.Upload = f.Logs.Upload == nil || *f.Logs.Upload
	for key, p := range map[string]string{"state_dir": c.StateDir, "vibe_ops.socket": c.OpsSocket} {
		if !filepath.IsAbs(p) {
			return Config{}, fmt.Errorf("%s: %s %q is not an absolute path", path, key, p)
		}
	}
	return c, nil
}
