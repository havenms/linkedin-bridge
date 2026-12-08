// mautrix-linkedin - A Matrix-LinkedIn puppeting bridge.
// Copyright (C) 2026 CommSync
//
// This program is free software: you can redistribute it and/or modify
// it under the terms of the GNU Affero General Public License as published by
// the Free Software Foundation, either version 3 of the License, or
// (at your option) any later version.
//
// This program is distributed in the hope that it will be useful,
// but WITHOUT ANY WARRANTY; without even the implied warranty of
// MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
// GNU Affero General Public License for more details.
//
// You should have received a copy of the GNU Affero General Public License
// along with this program.  If not, see <https://www.gnu.org/licenses/>.

package linkedingo

// CommSync: every LinkedIn request goes through a link gateway.
//
// The gateway gives the bridge one private plain-HTTP endpoint,
// `ANY /v1/fetch`. The bridge sends the real method, the real headers, and the
// real body to that endpoint. Two headers tell the gateway what to do:
//
//   - `X-Link-Login`: the credential of one sign-in.
//   - `X-Link-Url`: the absolute https URL to call.
//
// A program on the person's own computer makes the HTTPS call, and the answer
// streams back. That program sets the User-Agent, the client hints, and the
// cookies itself. When the gateway cannot carry a request, it answers with an
// `X-Link-Error` header. The gateway removes every `X-Link-*` header from a
// LinkedIn answer, so that header only comes from the gateway. Then it adds
// `X-Link-Upstream: 1` to every LinkedIn answer that it relays.
//
// LinkTransport turns a gateway answer with `X-Link-Error` into a *LinkError.
// It is a transport error, never a LinkedIn answer, so no status code of the
// gateway can look like a sign-out. An answer with neither header did not
// come from the gateway, so its outcome is unknown (LinkErrorUnknown). A
// body that breaks after the head is a *LinkError too (LinkErrorBodyCut).

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"time"
)

// The codes of a *LinkError. The gateway sends the other codes.
const (
	// LinkErrorNoGateway: the bridge config has no link_gateway_url.
	LinkErrorNoGateway = "no_gateway"
	// LinkErrorNoLogin: the sign-in has no link credential.
	LinkErrorNoLogin = "no_login"
	// LinkErrorInvalidLogin: the link credential holds a character that a
	// header value cannot carry.
	LinkErrorInvalidLogin = "invalid_login"
	// LinkErrorNotHTTPS: the bridge asked for a URL that is not https.
	LinkErrorNotHTTPS = "not_https"
	// LinkErrorGatewayDown: the bridge could not connect to the gateway.
	LinkErrorGatewayDown = "gateway_unreachable"
	// LinkErrorGatewayLost: the connection to the gateway broke during the request.
	LinkErrorGatewayLost = "gateway_lost"
	// LinkErrorDeviceOffline: no computer serves the sign-in now.
	LinkErrorDeviceOffline = "device_offline"
	// LinkErrorTunnelLost: the computer went away before LinkedIn answered.
	LinkErrorTunnelLost = "tunnel_lost"
	// LinkErrorBodyCut: the answer body broke after the head came.
	LinkErrorBodyCut = "body_cut"
	// LinkErrorUnknown: an answer with no gateway mark, or a code that is
	// not plain.
	LinkErrorUnknown = "unknown"
)

// notSentCodes are the codes that prove LinkedIn never got the request: the
// bridge, the gateway, or the program on the computer refused it before a
// connection to LinkedIn opened. Every other code can mean that LinkedIn got
// it. The program sends `unreachable` and `tls_failed` also when a
// connection broke after the request went out, so they are not here.
var notSentCodes = map[string]bool{
	LinkErrorNoGateway:     true,
	LinkErrorNoLogin:       true,
	LinkErrorInvalidLogin:  true,
	LinkErrorNotHTTPS:      true,
	LinkErrorGatewayDown:   true,
	LinkErrorDeviceOffline: true,
	"bad_login":            true,
	"missing_url":          true,
	"not_allowed":          true,
	"dns_failed":           true,
	"capped":               true,
}

// permanentCodes are not-sent codes that the same request gets again on a
// retry. The other not-sent codes can clear (a computer that comes online,
// a full cap that empties).
var permanentCodes = map[string]bool{
	LinkErrorNoGateway:    true,
	LinkErrorNoLogin:      true,
	LinkErrorInvalidLogin: true,
	LinkErrorNotHTTPS:     true,
	"bad_login":           true,
	"missing_url":         true,
	"not_allowed":         true,
}

// LinkError is a request that the link gateway could not carry.
type LinkError struct {
	// Code is the value of `X-Link-Error`, or one of the LinkError* codes.
	Code string
	// Status is the HTTP status of the gateway answer, or 0.
	Status int
	// Err is the connection error to the gateway, if any.
	Err error
}

func (e *LinkError) Error() string {
	msg := "CommSync Link could not carry the request: " + e.Code
	if e.Status != 0 {
		msg += fmt.Sprintf(" (HTTP %d)", e.Status)
	}
	if e.Err != nil {
		msg += ": " + e.Err.Error()
	}
	return msg
}

func (e *LinkError) Unwrap() error {
	return e.Err
}

// MaybeSent reports whether LinkedIn can have received the request.
// The answer is false only when the code proves that nothing left.
func (e *LinkError) MaybeSent() bool {
	return !notSentCodes[e.Code]
}

// Retryable reports whether the same request can go again safely: nothing
// left, and the cause can clear. The caller still decides by the method.
func (e *LinkError) Retryable() bool {
	return !e.MaybeSent() && !permanentCodes[e.Code]
}

// AsLinkError finds a *LinkError in the chain of err.
func AsLinkError(err error) (*LinkError, bool) {
	var linkErr *LinkError
	if errors.As(err, &linkErr) {
		return linkErr, true
	}
	return nil, false
}

// linkGatewayPool holds the connections to the gateway. All sign-ins share it.
// It never uses a proxy from the environment, and it never asks for gzip:
// the program on the person's computer decodes the body.
var linkGatewayPool http.RoundTripper = &http.Transport{
	Proxy: nil,
	DialContext: (&net.Dialer{
		Timeout:   10 * time.Second,
		KeepAlive: 30 * time.Second,
	}).DialContext,
	DisableCompression:  true,
	MaxIdleConns:        64,
	MaxIdleConnsPerHost: 64,
	IdleConnTimeout:     90 * time.Second,
	// The gateway sends a typed timed_out after the head timeout plus its
	// slack (at most 60 s + 10 s). This wait is a backstop above that, for a
	// gateway that went silent. It bounds the head only, so a long body (the
	// realtime stream) is not cut.
	ResponseHeaderTimeout: linkResponseHeaderTimeout,
}

const linkResponseHeaderTimeout = 75 * time.Second

// linkSlotsPerLogin is the most requests of one sign-in that are in flight at
// once. The program on the computer refuses a stream over its own cap of 16
// per connector (max_streams) with `capped`, and the realtime stream holds
// one of those for its whole life. 12 keeps a margin below that cap.
const linkSlotsPerLogin = 12

// loginSlots is the semaphore of one credential. users counts the requests
// that hold a slot or wait for one, under linkSlotsMu.
type loginSlots struct {
	sem   chan struct{}
	users int
}

// linkSlots holds one semaphore per credential, so that every client of one
// sign-in shares it. An entry lives only while a request of the credential
// holds a slot or waits for one, so ended sign-ins leave nothing behind. A
// new entry starts only when no request uses the old one, so the cap holds.
var (
	linkSlotsMu sync.Mutex
	linkSlots   = map[string]*loginSlots{}
)

// joinSlots counts one more user of the semaphore of login.
func joinSlots(login string) *loginSlots {
	linkSlotsMu.Lock()
	defer linkSlotsMu.Unlock()
	slots := linkSlots[login]
	if slots == nil {
		slots = &loginSlots{sem: make(chan struct{}, linkSlotsPerLogin)}
		linkSlots[login] = slots
	}
	slots.users++
	return slots
}

// leaveSlots counts one user less, and drops the entry of the last one.
func leaveSlots(login string, slots *loginSlots) {
	linkSlotsMu.Lock()
	defer linkSlotsMu.Unlock()
	slots.users--
	if slots.users == 0 && linkSlots[login] == slots {
		delete(linkSlots, login)
	}
}

// LinkTransport sends the requests of one sign-in to the link gateway.
// It is the only http.RoundTripper that the LinkedIn clients use.
type LinkTransport struct {
	fetchURL  string
	login     string
	loginCode string
	configErr error
	pool      http.RoundTripper
}

var _ http.RoundTripper = (*LinkTransport)(nil)

// NewLinkTransport returns the transport for one sign-in.
// gatewayURL is the base URL of the gateway, for example http://127.0.0.1:8444.
// login is the link credential of the sign-in.
// An empty or bad value gives a transport that refuses every request.
func NewLinkTransport(gatewayURL, login string) *LinkTransport {
	t := &LinkTransport{login: login, loginCode: checkLinkLogin(login), pool: linkGatewayPool}
	if gatewayURL == "" {
		return t
	}
	parsed, err := ParseLinkGatewayURL(gatewayURL)
	if err != nil {
		t.configErr = err
		return t
	}
	t.fetchURL = parsed.JoinPath("v1", "fetch").String()
	return t
}

// checkLinkLogin gives the refusal code for a credential that a header value
// cannot carry, or "" for a good one. The credential is visible ASCII only.
// The code never holds the value.
func checkLinkLogin(login string) string {
	if login == "" {
		return LinkErrorNoLogin
	}
	for i := 0; i < len(login); i++ {
		if login[i] <= ' ' || login[i] >= 0x7f {
			return LinkErrorInvalidLogin
		}
	}
	return ""
}

// ParseLinkGatewayURL checks the link_gateway_url value of the config.
// The credential goes in a header, so plain http is for loopback only.
func ParseLinkGatewayURL(gatewayURL string) (*url.URL, error) {
	parsed, err := url.Parse(gatewayURL)
	if err != nil {
		return nil, fmt.Errorf("invalid link gateway URL: %w", err)
	}
	if (parsed.Scheme != "http" && parsed.Scheme != "https") || parsed.Host == "" {
		return nil, fmt.Errorf("invalid link gateway URL: use an absolute http or https URL")
	}
	if parsed.RawQuery != "" || parsed.Fragment != "" || parsed.User != nil {
		return nil, fmt.Errorf("invalid link gateway URL: remove the query, the fragment, and the user info")
	}
	if parsed.Scheme == "http" && !isLoopbackHost(parsed.Hostname()) {
		return nil, fmt.Errorf("invalid link gateway URL: use https, or http to a loopback address only")
	}
	return parsed, nil
}

// isLoopbackHost is true for localhost, 127.0.0.0/8, and ::1.
func isLoopbackHost(host string) bool {
	if strings.EqualFold(host, "localhost") {
		return true
	}
	ip := net.ParseIP(host)
	return ip != nil && ip.IsLoopback()
}

type linkIdleTimeoutKey struct{}

// withLinkIdleTimeout asks the gateway to wait up to seconds between two
// chunks of the answer body. The realtime stream needs a long wait.
func withLinkIdleTimeout(ctx context.Context, seconds int) context.Context {
	return context.WithValue(ctx, linkIdleTimeoutKey{}, seconds)
}

func closeRequestBody(req *http.Request) {
	if req.Body != nil {
		_ = req.Body.Close()
	}
}

// isLinkHeader is true for a header that only the transport may set.
func isLinkHeader(name string) bool {
	return strings.HasPrefix(strings.ToLower(strings.TrimSpace(name)), "x-link-")
}

// cleanCode keeps a gateway code short and plain, because it goes into logs
// and into errors.
func cleanCode(code string) string {
	code = strings.TrimSpace(code)
	if code == "" || len(code) > 32 {
		return LinkErrorUnknown
	}
	for _, r := range code {
		if (r < 'a' || r > 'z') && r != '_' {
			return LinkErrorUnknown
		}
	}
	return code
}

// linkBody is the body of a relayed answer. It gives the slot back once, at
// the end of the body or at Close. A read error other than io.EOF is a
// *LinkError (LinkErrorBodyCut): the head came, so LinkedIn got the request,
// and the rest of the answer is lost.
type linkBody struct {
	body    io.ReadCloser
	status  int
	release func()
}

func (b *linkBody) Read(p []byte) (int, error) {
	n, err := b.body.Read(p)
	if err == io.EOF {
		b.release()
	} else if err != nil {
		b.release()
		if _, ok := AsLinkError(err); !ok {
			err = &LinkError{Code: LinkErrorBodyCut, Status: b.status, Err: err}
		}
	}
	return n, err
}

func (b *linkBody) Close() error {
	err := b.body.Close()
	b.release()
	return err
}

func (t *LinkTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	if err := req.Context().Err(); err != nil {
		closeRequestBody(req)
		return nil, err
	}
	refuse := func(code string, err error) (*http.Response, error) {
		closeRequestBody(req)
		return nil, &LinkError{Code: code, Err: err}
	}
	switch {
	case t == nil || t.fetchURL == "":
		var err error
		if t != nil {
			err = t.configErr
		}
		return refuse(LinkErrorNoGateway, err)
	case t.loginCode != "":
		return refuse(t.loginCode, nil)
	case req.URL == nil || req.URL.Scheme != "https" || req.URL.Host == "":
		return refuse(LinkErrorNotHTTPS, nil)
	}

	// Wait for a slot of this sign-in. A request that waits past its
	// context never left.
	slots := joinSlots(t.login)
	select {
	case slots.sem <- struct{}{}:
	case <-req.Context().Done():
		leaveSlots(t.login, slots)
		closeRequestBody(req)
		return nil, req.Context().Err()
	}
	var releaseOnce sync.Once
	release := func() {
		releaseOnce.Do(func() {
			<-slots.sem
			leaveSlots(t.login, slots)
		})
	}

	var body io.Reader
	if req.Body != nil {
		body = req.Body
	}
	out, err := http.NewRequestWithContext(req.Context(), req.Method, t.fetchURL, body)
	if err != nil {
		release()
		return refuse(LinkErrorGatewayDown, err)
	}
	out.ContentLength = req.ContentLength
	out.GetBody = req.GetBody
	out.Header = make(http.Header, len(req.Header)+4)
	for name, values := range req.Header {
		if isLinkHeader(name) {
			continue
		}
		out.Header[name] = values
	}
	// The program on the person's computer sets the User-Agent. An empty
	// value stops Go from sending its own.
	out.Header["User-Agent"] = []string{""}
	out.Header.Set("X-Link-Login", t.login)
	out.Header.Set("X-Link-Url", req.URL.String())
	if seconds, ok := req.Context().Value(linkIdleTimeoutKey{}).(int); ok && seconds > 0 {
		out.Header.Set("X-Link-Idle-Timeout", strconv.Itoa(seconds))
	}

	resp, err := t.pool.RoundTrip(out)
	if err != nil {
		release()
		if ctxErr := req.Context().Err(); ctxErr != nil {
			return nil, ctxErr
		}
		code := LinkErrorGatewayLost
		var opErr *net.OpError
		if errors.As(err, &opErr) && opErr.Op == "dial" {
			code = LinkErrorGatewayDown
		}
		return nil, &LinkError{Code: code, Err: err}
	}
	code := resp.Header.Get("X-Link-Error")
	if code == "" && resp.Header.Get("X-Link-Upstream") != "1" {
		// Not a gateway answer: the outcome is unknown.
		code = LinkErrorUnknown
	}
	if code != "" {
		_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))
		_ = resp.Body.Close()
		release()
		return nil, &LinkError{Code: cleanCode(code), Status: resp.StatusCode}
	}
	resp.Header.Del("X-Link-Upstream")
	resp.Request = req
	if resp.Body == nil {
		resp.Body = http.NoBody
	}
	if resp.Body == http.NoBody || req.Method == http.MethodHead {
		// Nothing to read, and a caller may never close it.
		release()
	}
	resp.Body = &linkBody{body: resp.Body, status: resp.StatusCode, release: release}
	return resp, nil
}

// refusingTransport is the transport of a client that got none.
// It refuses every request, so no client can reach LinkedIn directly.
var refusingTransport http.RoundTripper = NewLinkTransport("", "")
