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

// Package hub is the small part of the Pantahub REST API the agent uses:
// registration, login, the baseline trail and object transfers.
package hub

import (
	"bytes"
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/pantacor/pantahub-devmode-mqtt-agent/internal/config"
	"github.com/pantacor/pantahub-devmode-mqtt-agent/internal/state"
)

// Errors the callers branch on.
var (
	ErrUnauthorized = errors.New("unauthorized")
	ErrForbidden    = errors.New("forbidden")
	ErrNotFound     = errors.New("not found")
	ErrUnexpected   = errors.New("unexpected response")
	ErrMissingField = errors.New("missing field")
	// ErrTwoFactor means the account needs a second login step the agent cannot do.
	ErrTwoFactor = errors.New("this account uses two-factor login")
)

// RESTTimeout bounds a REST exchange.
const RESTTimeout = 30 * time.Second

// idleTimeout is how long an object transfer may stand still.
const idleTimeout = 60 * time.Second

// maxResponse bounds a REST answer held in memory.
const maxResponse = 8 << 20

// Client is a Pantahub REST client.
type Client struct {
	host string
	port int
	TLS  *tls.Config
	rest *http.Client
	bulk *http.Client
	// token is the session token; the log upload logs in again on its own
	// goroutine, so it is guarded.
	tokenMu sync.Mutex
	token   string
	// AutoToken is the auto-join token sent when registering.
	AutoToken string
	// Creds are the device's PRN and secret.
	Creds state.Creds

	// skew is the Hub's clock minus the device's, in nanoseconds, from the
	// Date of the last answer; skewKnown is set once one arrived.
	skew      atomic.Int64
	skewKnown atomic.Bool
}

// Now is the Hub's time, judged by the Date of its last answer; false until one arrived.
func (c *Client) Now() (time.Time, bool) {
	if !c.skewKnown.Load() {
		return time.Now(), false
	}
	return time.Now().Add(time.Duration(c.skew.Load())), true
}

func (c *Client) noteDate(res *http.Response) {
	if t, err := http.ParseTime(res.Header.Get("Date")); err == nil {
		c.skew.Store(int64(time.Until(t)))
		c.skewKnown.Store(true)
	}
}

// New returns a client for the Hub in cfg; tlsCfg nil means the system roots.
func New(cfg config.Hub, tlsCfg *tls.Config) *Client {
	tr := func() *http.Transport {
		return &http.Transport{
			Proxy:               http.ProxyFromEnvironment,
			DialContext:         (&net.Dialer{Timeout: RESTTimeout}).DialContext,
			TLSClientConfig:     tlsCfg,
			TLSHandshakeTimeout: RESTTimeout,
			DisableKeepAlives:   true,
		}
	}
	return &Client{
		host: cfg.Host, port: cfg.Port, TLS: tlsCfg,
		rest: &http.Client{Transport: tr(), Timeout: RESTTimeout},
		// Object transfers have no overall deadline; an idle timeout on the body stops stalls.
		bulk: &http.Client{Transport: tr()},
	}
}

// Authority is host or host:port for the URL.
func Authority(host string, port int) string {
	if port == 443 {
		if strings.Contains(host, ":") {
			return "[" + host + "]"
		}
		return host
	}
	return net.JoinHostPort(host, strconv.Itoa(port))
}

func (c *Client) base() string { return "https://" + Authority(c.host, c.port) }

// HTTPError is an answer with an error status. It matches the error the
// status stands for (ErrUnauthorized, ErrForbidden, ErrNotFound or
// ErrUnexpected) with errors.Is.
type HTTPError struct {
	Code int
	// Message is the start of the Hub's answer text, to show the person why.
	Message string
	err     error
}

func (e *HTTPError) Error() string {
	if e.err == nil {
		return fmt.Sprintf("HTTP %d", e.Code)
	}
	return e.err.Error()
}

func (e *HTTPError) Unwrap() error { return e.err }

func statusError(code int) error {
	switch {
	case code >= 200 && code < 300:
		return nil
	case code == 401:
		return &HTTPError{Code: code, err: ErrUnauthorized}
	case code == 403:
		return &HTTPError{Code: code, err: ErrForbidden}
	case code == 404:
		return &HTTPError{Code: code, err: ErrNotFound}
	}
	return &HTTPError{Code: code, err: fmt.Errorf("%w: HTTP %d", ErrUnexpected, code)}
}

// shortMessage is the Hub's answer text on one line, cut to a readable length.
func shortMessage(data []byte) string {
	m := strings.Join(strings.Fields(string(data)), " ")
	if len(m) > 200 {
		m = m[:200]
	}
	return m
}

func (c *Client) getToken() string {
	c.tokenMu.Lock()
	defer c.tokenMu.Unlock()
	return c.token
}

func (c *Client) setToken(t string) {
	c.tokenMu.Lock()
	c.token = t
	c.tokenMu.Unlock()
}

type request struct {
	ctx          context.Context
	method, path string
	body         []byte
	headers      map[string]string
	auth         bool
}

func (c *Client) newRequest(ctx context.Context, method, rawURL string, body io.Reader) (*http.Request, error) {
	req, err := http.NewRequestWithContext(ctx, method, rawURL, body)
	if err != nil {
		return nil, err
	}
	req.Header.Set("User-Agent", config.UserAgent())
	return req, nil
}

// do sends the request and decodes a JSON answer into out when it is not nil.
func (c *Client) do(r request, out any) error {
	var body io.Reader
	if r.body != nil {
		body = bytes.NewReader(r.body)
	}
	ctx := r.ctx
	if ctx == nil {
		ctx = context.Background()
	}
	req, err := c.newRequest(ctx, r.method, c.base()+r.path, body)
	if err != nil {
		return err
	}
	if r.body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	if r.auth {
		req.Header.Set("Authorization", "Bearer "+c.getToken())
	}
	for k, v := range r.headers {
		req.Header.Set(k, v)
	}
	res, err := c.rest.Do(req)
	if err != nil {
		return err
	}
	defer func() { _ = res.Body.Close() }() // read in full or abandoned
	c.noteDate(res)
	data, err := io.ReadAll(io.LimitReader(res.Body, maxResponse+1))
	if err != nil {
		return err
	}
	if len(data) > maxResponse {
		return fmt.Errorf("%w: %s %s is over %d bytes", ErrUnexpected, r.method, r.path, maxResponse)
	}
	if err := statusError(res.StatusCode); err != nil {
		var he *HTTPError
		if errors.As(err, &he) {
			he.Message = shortMessage(data)
		}
		return err
	}
	if out != nil {
		if err := json.Unmarshal(data, out); err != nil {
			return fmt.Errorf("%w: %v", ErrUnexpected, err)
		}
	}
	return nil
}

// Registration is the answer to POST /devices/.
type Registration struct {
	ID     string `json:"id"`
	Prn    string `json:"prn"`
	Secret string `json:"secret"`
	Nick   string `json:"nick"`
	// Owner is empty until a user claims the device.
	Owner string `json:"owner"`
	// Challenge is presented by a user to claim the device.
	Challenge string `json:"challenge"`
}

func (r Registration) valid() bool { return r.ID != "" && r.Prn != "" && r.Secret != "" }

// Register registers the device. With an auto-join token (sent as a header,
// never in the body) the Hub gives it to the token's owner; without one it
// registers unclaimed and returns a challenge.
func (c *Client) Register() (Registration, error) {
	var reg Registration
	r := request{method: http.MethodPost, path: "/devices/", body: []byte("{}")}
	if c.AutoToken != "" {
		r.headers = map[string]string{"Pantahub-Devices-Auto-Token-V1": c.AutoToken}
	}
	if err := c.do(r, &reg); err != nil {
		return reg, err
	}
	if !reg.valid() {
		return reg, ErrMissingField
	}
	return reg, nil
}

// LoginUser logs a user in with a nick or email and returns the session token.
func (c *Client) LoginUser(username, password string) (string, error) {
	body, _ := json.Marshal(map[string]string{"username": username, "password": password})
	var res struct {
		Token       string `json:"token"`
		MFARequired bool   `json:"mfa_required"`
	}
	if err := c.do(request{method: http.MethodPost, path: "/auth/login", body: body}, &res); err != nil {
		return "", err
	}
	if res.MFARequired {
		return "", ErrTwoFactor
	}
	if res.Token == "" {
		return "", ErrMissingField
	}
	return res.Token, nil
}

// RegisterAs registers a device owned by the user the token belongs to.
func (c *Client) RegisterAs(userToken string) (Registration, error) {
	var reg Registration
	r := request{method: http.MethodPost, path: "/devices/", body: []byte("{}"),
		headers: map[string]string{"Authorization": "Bearer " + userToken}}
	if err := c.do(r, &reg); err != nil {
		return reg, err
	}
	if !reg.valid() {
		return reg, ErrMissingField
	}
	return reg, nil
}

// Login exchanges the device PRN and secret for a session token.
func (c *Client) Login() error {
	if c.Creds.Prn == "" || c.Creds.Secret == "" {
		return ErrUnauthorized
	}
	body, _ := json.Marshal(map[string]string{"username": c.Creds.Prn, "password": c.Creds.Secret})
	var res struct {
		Token string `json:"token"`
	}
	if err := c.do(request{method: http.MethodPost, path: "/auth/login", body: body}, &res); err != nil {
		return err
	}
	if res.Token == "" {
		return ErrMissingField
	}
	c.setToken(res.Token)
	return nil
}

// DeviceInfo is what a device needs to know about itself after logging in.
type DeviceInfo struct {
	Owner     string `json:"owner"`
	OwnerNick string `json:"owner-nick"`
	Challenge string `json:"challenge"`
}

// GetDevice reads the device's own record.
func (c *Client) GetDevice(id string) (DeviceInfo, error) {
	var info DeviceInfo
	err := c.do(request{method: http.MethodGet, path: "/devices/" + url.PathEscape(id), auth: true}, &info)
	return info, err
}

// SetNick renames the device. The Hub only lets a device that has an owner do it.
// An error status comes back as an *HTTPError.
func (c *Client) SetNick(id, nick string) error {
	body, _ := json.Marshal(map[string]string{"nick": nick})
	return c.do(request{method: http.MethodPatch, path: "/devices/" + url.PathEscape(id), body: body, auth: true}, nil)
}

// PostLogs posts a JSON array of log entries to /logs/, as Pantavisor does.
// An error status comes back as an *HTTPError.
func (c *Client) PostLogs(ctx context.Context, entries []byte) error {
	return c.do(request{ctx: ctx, method: http.MethodPost, path: "/logs/", body: entries, auth: true}, nil)
}

// EnsureTrail posts the factory state as the device's trail when it has none.
// The Hub creates step 0 marked DONE; the state must reference no objects.
func (c *Client) EnsureTrail(stateJSON []byte) (posted bool, err error) {
	var trails []json.RawMessage
	if err := c.do(request{method: http.MethodGet, path: "/trails/", auth: true}, &trails); err != nil {
		return false, err
	}
	if len(trails) > 0 {
		return false, nil
	}
	return true, c.do(request{method: http.MethodPost, path: "/trails/", body: stateJSON, auth: true}, nil)
}

// onHub rewrites a signed URL onto the configured Hub host: signed URLs name
// the Hub's public host, which may differ from the one the device reaches it by.
func (c *Client) onHub(signed string) (string, error) {
	u, err := url.Parse(signed)
	if err != nil || u.Path == "" {
		return "", fmt.Errorf("%w: bad signed url", ErrUnexpected)
	}
	out := c.base() + u.EscapedPath()
	if u.RawQuery != "" {
		out += "?" + u.RawQuery
	}
	return out, nil
}

// UploadObject PUTs size bytes from body to a signed upload URL.
func (c *Client) UploadObject(ctx context.Context, signedURL string, body io.Reader, size int64) error {
	target, err := c.onHub(signedURL)
	if err != nil {
		return err
	}
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	ir := &idleReader{r: body, timer: time.AfterFunc(idleTimeout, cancel), until: true}
	defer ir.timer.Stop()
	req, err := c.newRequest(ctx, http.MethodPut, target, ir)
	if err != nil {
		return err
	}
	req.ContentLength = size
	res, err := c.bulk.Do(req)
	if err != nil {
		return err
	}
	defer func() { _ = res.Body.Close() }() // read in full or abandoned
	if _, err := io.Copy(io.Discard, res.Body); err != nil {
		return err
	}
	return statusError(res.StatusCode)
}

// DownloadObject GETs a signed download URL into w.
func (c *Client) DownloadObject(ctx context.Context, signedURL string, w io.Writer) (int64, error) {
	target, err := c.onHub(signedURL)
	if err != nil {
		return 0, err
	}
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	req, err := c.newRequest(ctx, http.MethodGet, target, nil)
	if err != nil {
		return 0, err
	}
	res, err := c.bulk.Do(req)
	if err != nil {
		return 0, err
	}
	defer func() { _ = res.Body.Close() }() // read in full or abandoned
	if err := statusError(res.StatusCode); err != nil {
		return 0, err
	}
	ir := &idleReader{r: res.Body, timer: time.AfterFunc(idleTimeout, cancel)}
	defer ir.timer.Stop()
	return io.Copy(w, ir)
}

// idleReader cancels the request when no byte moves for idleTimeout.
type idleReader struct {
	r     io.Reader
	timer *time.Timer
	// until keeps the timer armed at the end, so a stalled answer is caught too.
	until bool
}

func (i *idleReader) Read(p []byte) (int, error) {
	n, err := i.r.Read(p)
	if n > 0 || (errors.Is(err, io.EOF) && i.until) {
		i.timer.Reset(idleTimeout)
	} else if err != nil {
		i.timer.Stop()
	}
	if errors.Is(err, context.Canceled) {
		err = fmt.Errorf("transfer stalled for %s: %w", idleTimeout, err)
	}
	return n, err
}
