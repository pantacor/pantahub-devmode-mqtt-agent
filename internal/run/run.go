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

// Package run is the connector's main loop: it logs in, opens the MQTT
// session, answers the Hub's commands through vibe-ops and keeps
// device-meta current.
package run

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"net/http"
	"os"
	"path/filepath"
	"reflect"
	"time"

	mqtt "github.com/eclipse/paho.mqtt.golang"
	"github.com/eclipse/paho.mqtt.golang/packets"

	"github.com/pantacor/pantahub-devmode-mqtt-agent/internal/commands"
	"github.com/pantacor/pantahub-devmode-mqtt-agent/internal/config"
	"github.com/pantacor/pantahub-devmode-mqtt-agent/internal/hub"
	"github.com/pantacor/pantahub-devmode-mqtt-agent/internal/logpush"
	"github.com/pantacor/pantahub-devmode-mqtt-agent/internal/state"
	"github.com/pantacor/pantahub-devmode-mqtt-agent/internal/sysmeta"
	"github.com/pantacor/pantahub-devmode-mqtt-agent/internal/topics"
	"github.com/pantacor/pantahub-devmode-mqtt-agent/internal/vibeops"
	"github.com/pantacor/pantahub-devmode-mqtt-agent/internal/wire"
)

const (
	mqttTimeout   = 30 * time.Second
	keepaliveS    = 60
	sampleEvery   = 10 * time.Second // how often the cheap system facts are read
	describeEvery = time.Minute      // how often the services and the image are asked for
	heartbeat     = time.Minute      // device-meta goes out at least this often
	claimEvery    = 15 * time.Second
	credsEvery    = 10 * time.Second
	maxSeen       = 1024
	backoffBase   = 2 * time.Second
	backoffMax    = 5 * time.Minute
	mqttPath      = "/mqtt/"
	stubFactory   = `{"#spec":"pantavisor-service-system@1"}`
	devmodeMetaOn = "pantavisor.devmode"
)

// retiredMeta are the keys older versions published and the Hub now asks for.
var retiredMeta = []string{"pantavisor.sdk.sdk", "pantavisor.sdk.instructions", "pantavisor.sdk.instructions.truncated"}

// ErrRefused means the broker refused the session.
var errRefused = errors.New("broker refused the session")

// Agent holds what one run needs.
type Agent struct {
	cfg  config.Config
	dir  state.Dir
	hub  *hub.Client
	conn *wire.Connector

	seen *commands.Seen
	last map[string]any // device-meta as last published
	sys  *sysmeta.Reader
	// what is kept between samples
	static  map[string]any // read at connect
	desc    describeCache
	sentAt  time.Time // when device-meta last went out
	opsDown bool      // vibe-ops did not answer the last describe
	logf    func(string, ...any)

	credsEvery time.Duration // how often to look for credentials while unregistered
}

// describeCache is the last answer of describe.
type describeCache struct {
	at   time.Time
	meta map[string]any
}

// tempDir keeps the Hub objects being handed to vibe-ops.
const tempDir = "tmp"

// New builds the connector for a validated config. h must have no credentials yet.
func New(cfg config.Config, h *hub.Client) (*Agent, error) {
	dir := state.Dir(cfg.StateDir)
	// objects left by a run that stopped in the middle of a download
	if err := os.RemoveAll(dir.Path(tempDir)); err != nil {
		return nil, err
	}
	conn := wire.New(wire.Options{
		Ops: &vibeops.Client{Socket: cfg.OpsSocket}, Objects: h, HubHost: cfg.Hub.Host,
		TempDir: filepath.Join(cfg.StateDir, tempDir), Self: config.Self,
	})
	a := &Agent{cfg: cfg, dir: dir, hub: h, conn: conn, sys: sysmeta.New(cfg.StateDir), logf: log.Printf, credsEvery: credsEvery}
	a.seen = commands.NewSeen(maxSeen, dir.LoadSeenCommands()...)
	return a, nil
}

// Backoff is the wait after the attempt-th failure in a row, doubling up to a cap.
func Backoff(attempt int) time.Duration {
	d := backoffBase << min(max(attempt-1, 0), 10)
	return min(d, backoffMax)
}

// Run keeps the agent connected until ctx ends.
func (a *Agent) Run(ctx context.Context) error {
	defer a.conn.Close()
	creds, ok := a.waitForCreds(ctx)
	if !ok {
		return ctx.Err()
	}
	a.hub.Creds = creds
	if p := a.logPusher(); p != nil {
		done := make(chan struct{})
		go func() { defer close(done); p.Run(ctx) }()
		defer func() { <-done }()
	}
	failures := 0
	for ctx.Err() == nil {
		start := time.Now()
		err := a.session(ctx)
		if ctx.Err() != nil {
			break
		}
		// A session that lasted a while was healthy; start the backoff over.
		if time.Since(start) > time.Minute {
			failures = 0
		}
		failures++
		wait := Backoff(failures)
		if errors.Is(err, errUnclaimed) {
			wait = claimEvery
		} else if err != nil {
			a.logf("session ended: %v; retrying in %s", err, wait)
		}
		select {
		case <-ctx.Done():
		case <-time.After(wait):
		}
	}
	return ctx.Err()
}

// waitForCreds returns the credentials, waiting for "register" to save them
// when the device has none yet. It returns false when ctx ends first.
func (a *Agent) waitForCreds(ctx context.Context) (state.Creds, bool) {
	creds, ok := a.dir.LoadCreds()
	if ok {
		return creds, true
	}
	a.logf("not registered with a Hub: waiting for credentials (run \"pantahub-devmode-agent register\" to connect)")
	tick := time.NewTicker(a.credsEvery)
	defer tick.Stop()
	for {
		select {
		case <-ctx.Done():
			return state.Creds{}, false
		case <-tick.C:
		}
		if creds, ok = a.dir.LoadCreds(); ok {
			a.logf("credentials found, connecting to the Hub")
			return creds, true
		}
	}
}

// logPusher uploads the logs on its own goroutine, so the MQTT loop never
// waits for it; nil when the config turns it off.
func (a *Agent) logPusher() *logpush.Pusher {
	if !a.cfg.Logs.Upload {
		return nil
	}
	return &logpush.Pusher{Logs: a.conn, Hub: a.hub, Dir: a.dir, Self: config.Self, Logf: a.logf}
}

var errUnclaimed = errors.New("the device is not claimed yet")

// session is one login, trail check and MQTT connection; it returns when the connection ends.
func (a *Agent) session(ctx context.Context) error {
	if err := a.hub.Login(); err != nil {
		return fmt.Errorf("login: %w", err)
	}
	id := state.DeviceID(a.hub.Creds.Prn)
	info, err := a.hub.GetDevice(id)
	if err != nil {
		return fmt.Errorf("device lookup: %w", err)
	}
	if info.Owner == "" {
		a.logf("waiting to be claimed: claim device %s with the challenge register printed", id)
		return errUnclaimed
	}
	// The Hub lists a device's revisions from its trail: post the factory state once.
	if posted, err := a.hub.EnsureTrail([]byte(stubFactory)); err != nil {
		return fmt.Errorf("baseline: %w", err)
	} else if posted {
		a.logf("baseline posted (factory state, rev 0)")
	}
	return a.connect(ctx, id)
}

func (a *Agent) brokerURL() string {
	return "wss://" + hub.Authority(a.cfg.Hub.Host, a.cfg.Hub.Port) + mqttPath
}

func connectErr(tok mqtt.Token) error {
	if !tok.WaitTimeout(mqttTimeout + 5*time.Second) {
		return errors.New("mqtt connect timed out")
	}
	err := tok.Error()
	for _, refused := range []error{
		packets.ErrorRefusedBadProtocolVersion, packets.ErrorRefusedIDRejected,
		packets.ErrorRefusedServerUnavailable, packets.ErrorRefusedBadUsernameOrPassword,
		packets.ErrorRefusedNotAuthorised,
	} {
		if errors.Is(err, refused) {
			return fmt.Errorf("%w: %v", errRefused, err)
		}
	}
	return err
}

func wait(tok mqtt.Token) error {
	if !tok.WaitTimeout(mqttTimeout) {
		return errors.New("mqtt operation timed out")
	}
	if st, ok := tok.(*mqtt.SubscribeToken); ok {
		for topic, qos := range st.Result() {
			if qos == 0x80 {
				return fmt.Errorf("subscription to %s refused", topic)
			}
		}
	}
	return tok.Error()
}

func (a *Agent) connect(ctx context.Context, id string) error {
	statusTopic := topics.Topic(id, topics.Status)
	lost := make(chan error, 1)
	inbox := make(chan mqtt.Message, 16)
	o := mqtt.NewClientOptions().
		AddBroker(a.brokerURL()).
		SetClientID(id).
		SetUsername(a.hub.Creds.Prn).
		SetPassword(a.hub.Creds.Secret).
		SetCleanSession(false). // the device id is stable across reconnects
		SetKeepAlive(keepaliveS*time.Second).
		SetPingTimeout(mqttTimeout).
		SetConnectTimeout(mqttTimeout).
		SetWriteTimeout(mqttTimeout).
		SetTLSConfig(a.hub.TLS).
		SetHTTPHeaders(http.Header{"User-Agent": {config.UserAgent()}}).
		SetAutoReconnect(false). // the loop reconnects through login
		SetConnectRetry(false).
		SetProtocolVersion(4).
		SetWill(statusTopic, topics.StatusOffline, 1, true).
		SetDefaultPublishHandler(func(_ mqtt.Client, m mqtt.Message) {
			select {
			case inbox <- m:
			default:
				a.logf("command queue full, dropping a message")
			}
		}).
		SetConnectionLostHandler(func(_ mqtt.Client, err error) {
			select {
			case lost <- err:
			default:
			}
		})
	c := mqtt.NewClient(o)
	if err := connectErr(c.Connect()); err != nil {
		return fmt.Errorf("mqtt connect: %w", err)
	}
	defer func() {
		// A clean disconnect does not fire the will, so say it ourselves.
		_ = wait(c.Publish(statusTopic, 1, true, topics.StatusOffline))
		c.Disconnect(250)
	}()
	if err := wait(c.Subscribe(topics.Topic(id, topics.Commands), 1, nil)); err != nil {
		return fmt.Errorf("subscribe: %w", err)
	}
	if err := wait(c.Publish(statusTopic, 1, true, topics.StatusOnline)); err != nil {
		return fmt.Errorf("online status: %w", err)
	}
	a.logf("connected to %s as device %s", a.brokerURL(), id)
	a.last = nil
	a.static = a.sys.Static()
	a.desc = describeCache{}
	a.forwardMeta(c, id, true)
	tick := time.NewTicker(sampleEvery)
	defer tick.Stop()
	for {
		select {
		case <-ctx.Done():
			return nil
		case err := <-lost:
			return fmt.Errorf("connection lost: %w", err)
		case m := <-inbox:
			a.onCommand(ctx, c, id, m.Payload())
		case <-tick.C:
			a.forwardMeta(c, id, false)
		}
	}
}

// hubNow is the Hub's time, so a device clock that is off does not expire commands.
func (a *Agent) hubNow() time.Time {
	t, _ := a.hub.Now()
	return t
}

func (a *Agent) onCommand(ctx context.Context, c mqtt.Client, id string, payload []byte) {
	req, err := commands.Parse(payload)
	if err != nil {
		a.logf("command ignored: %v", err)
		return
	}
	now := a.hubNow()
	// The Hub redelivers (QoS 1, persistent session): run an id once.
	if !a.seen.AddUntil(req.ID, req.ExpiresAt, now) {
		a.logf("command %s (%s) already executed, ignored", req.ID, req.Cmd)
		return
	}
	if err := a.dir.StoreSeenCommands(a.seen.IDs()); err != nil {
		a.logf("could not save executed command ids: %v", err)
	}
	publish := func(res commands.Result) {
		a.logf("command %s %s: %s %s", res.ID, res.Cmd, res.Status, res.Error)
		body, _ := json.Marshal(res)
		if err := wait(c.Publish(topics.Topic(id, topics.CommandsResult), 1, false, body)); err != nil {
			a.logf("command %s result not published: %v", res.ID, err)
		}
		if res.Status == commands.StatusOK {
			switch req.Cmd {
			case "DEV_BEGIN", "DEV_END", "RESET":
				a.forwardMeta(c, id, true)
			}
		}
	}
	if !a.conn.Handles(req.Cmd) {
		publish(commands.Rejected(req, fmt.Sprintf("command %q is not supported by this agent", req.Cmd)))
		return
	}
	if why := commands.Check(req, now); why != "" {
		publish(commands.Rejected(req, why))
		return
	}
	a.conn.Submit(ctx, req, req.ExpiresAt.Sub(now), publish)
}

// metaNow is the device-meta to publish: the system's facts, the image's and
// the connector's own. describe is asked again only when refresh is set or
// its last answer is old, because it runs the service manager; while
// vibe-ops does not answer it is asked at every sample, and the last
// answer is kept with devmode reported as not allowed.
func (a *Agent) metaNow(refresh bool) map[string]any {
	if refresh || a.opsDown || a.desc.meta == nil || time.Since(a.desc.at) >= describeEvery {
		ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
		m, err := a.conn.DeviceMeta(ctx)
		cancel()
		switch {
		case err != nil:
			if !a.opsDown {
				a.logf("vibe-ops does not answer, devmode is reported as not allowed until it does: %v", err)
			}
			a.opsDown = true
			m = map[string]any{}
			for k, v := range a.desc.meta {
				m[k] = v
			}
			m["pantavisor.devmode.allowed"] = "0"
		case a.opsDown:
			a.logf("vibe-ops answers again")
			a.opsDown = false
		}
		a.desc = describeCache{at: time.Now(), meta: m}
	}
	m := map[string]any{}
	for _, part := range []map[string]any{a.static, a.sys.Dynamic(), a.desc.meta, AgentMeta()} {
		for k, v := range part {
			m[k] = v
		}
	}
	return m
}

// AgentMeta is what tells the Hub the device is managed over MQTT by this connector.
func AgentMeta() map[string]any {
	return map[string]any{
		"pantavisor.sdk.mode":    "mqtt",
		"pantavisor.sdk.version": config.Version,
		// the Hub shows this name instead of pv-mqtt-sdk
		"pantavisor.sdk.agent": "pantahub-devmode-agent",
	}
}

// MetaPatch is the device-meta PATCH from last to cur: changed keys, and null
// for keys that went away. The first one (last nil) also clears a devmode
// marker an earlier run left on the Hub. Nil means nothing changed.
func MetaPatch(last, cur map[string]any) []byte {
	patch := map[string]any{}
	for k, v := range cur {
		if old, ok := last[k]; !ok || !reflect.DeepEqual(old, v) {
			patch[k] = v
		}
	}
	for k := range last {
		if _, ok := cur[k]; !ok {
			patch[k] = nil
		}
	}
	if last == nil {
		if _, on := cur[devmodeMetaOn]; !on {
			patch[devmodeMetaOn] = nil
		}
		// earlier versions published these; the Hub now asks with DESCRIBE
		for _, k := range retiredMeta {
			patch[k] = nil
		}
	}
	if len(patch) == 0 {
		return nil
	}
	b, _ := json.Marshal(patch)
	return b
}

// PlanMeta is the device-meta PATCH to send, and what the Hub then holds.
// A key that moved by less than Pantavisor would send is left at its old
// value; time goes along with anything sent. A heartbeat sends the moving
// facts even when nothing moved. A nil patch means nothing is due.
func PlanMeta(last, cur map[string]any, heartbeat bool) ([]byte, map[string]any) {
	eff := make(map[string]any, len(cur))
	for k, v := range cur {
		if old, ok := last[k]; ok && !sysmeta.Significant(k, old, v) {
			v = old
		}
		eff[k] = v
	}
	patch := MetaPatch(last, eff)
	if patch == nil && !heartbeat {
		return nil, last
	}
	carried := []string{sysmeta.KeyTime}
	if heartbeat {
		carried = append(carried, sysmeta.KeySysinfo, sysmeta.KeyStorage)
	}
	for _, k := range carried {
		if v, ok := cur[k]; ok {
			eff[k] = v
		}
	}
	return MetaPatch(last, eff), eff
}

// forwardMeta publishes what changed. refresh asks describe again.
func (a *Agent) forwardMeta(c mqtt.Client, id string, refresh bool) {
	patch, sent := PlanMeta(a.last, a.metaNow(refresh), time.Since(a.sentAt) >= heartbeat)
	if patch == nil {
		return
	}
	if err := wait(c.Publish(topics.Topic(id, topics.DeviceMeta), 1, false, patch)); err != nil {
		a.logf("device-meta not published: %v", err)
		return
	}
	a.last, a.sentAt = sent, time.Now()
}
