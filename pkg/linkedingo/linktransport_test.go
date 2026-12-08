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

import (
	"bufio"
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// The tests in this file use a fake link gateway on loopback. No test
// contacts LinkedIn or any other outside host.

type gatewayCall struct {
	Method string
	Path   string
	Header http.Header
	Body   string
}

type fakeGateway struct {
	*httptest.Server
	mu    sync.Mutex
	calls []gatewayCall
}

func newFakeGateway(t *testing.T, answer func(w http.ResponseWriter, r *http.Request)) *fakeGateway {
	t.Helper()
	g := &fakeGateway{}
	g.Server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		g.mu.Lock()
		g.calls = append(g.calls, gatewayCall{Method: r.Method, Path: r.URL.Path, Header: r.Header.Clone(), Body: string(body)})
		g.mu.Unlock()
		answer(w, r)
	}))
	t.Cleanup(g.Close)
	return g
}

func (g *fakeGateway) Calls() []gatewayCall {
	g.mu.Lock()
	defer g.mu.Unlock()
	return append([]gatewayCall(nil), g.calls...)
}

// relayed marks an answer the way the gateway marks every LinkedIn answer
// that it relays. Call it before WriteHeader.
func relayed(w http.ResponseWriter) {
	w.Header().Set("X-Link-Upstream", "1")
}

// fastRetries makes the waits of DoRaw short for one test.
func fastRetries(t *testing.T) {
	t.Helper()
	old, oldUpstream := linkRetryBase, upstreamRetryBase
	linkRetryBase, upstreamRetryBase = 5*time.Millisecond, 5*time.Millisecond
	t.Cleanup(func() { linkRetryBase, upstreamRetryBase = old, oldUpstream })
}

// A LinkedIn 502, 503, or 504 is an answer: LinkedIn got the request. A GET
// or a HEAD tries again; a write returns the answer at once, so a message
// is never sent twice.
func TestDoRawRepeatsOnlySafeMethodsOnALinkedIn5xx(t *testing.T) {
	fastRetries(t)
	for _, tc := range []struct {
		method    string
		status    int
		wantCalls int
		wantFinal int
	}{
		{http.MethodGet, http.StatusServiceUnavailable, 2, http.StatusOK},
		{http.MethodHead, http.StatusBadGateway, 2, http.StatusOK},
		{http.MethodPost, http.StatusServiceUnavailable, 1, http.StatusServiceUnavailable},
		{http.MethodPost, http.StatusBadGateway, 1, http.StatusBadGateway},
		{http.MethodPost, http.StatusGatewayTimeout, 1, http.StatusGatewayTimeout},
		{http.MethodPut, http.StatusServiceUnavailable, 1, http.StatusServiceUnavailable},
		{http.MethodDelete, http.StatusBadGateway, 1, http.StatusBadGateway},
		{http.MethodPatch, http.StatusGatewayTimeout, 1, http.StatusGatewayTimeout},
	} {
		t.Run(fmt.Sprintf("%s %d", tc.method, tc.status), func(t *testing.T) {
			var n atomic.Int32
			gateway := newFakeGateway(t, func(w http.ResponseWriter, _ *http.Request) {
				relayed(w)
				if n.Add(1) == 1 {
					w.WriteHeader(tc.status)
					return
				}
				w.WriteHeader(http.StatusOK)
			})
			client := NewClient(context.Background(), NewURN(""), signedInJar(t), NewLinkTransport(gateway.URL, "login-credential"), "", "", "", Handlers{})
			resp, err := client.newAuthedRequest(tc.method, "https://www.linkedin.com/voyager/api/x").WithCSRF().DoRaw(context.Background())
			require.NoError(t, err)
			_ = resp.Body.Close()
			assert.Equal(t, tc.wantFinal, resp.StatusCode)
			assert.Len(t, gateway.Calls(), tc.wantCalls)
		})
	}
}

// gatewayRefusal answers the way the gateway does when it cannot carry a request.
func gatewayRefusal(status int, code string) func(http.ResponseWriter, *http.Request) {
	return func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("X-Link-Error", code)
		w.WriteHeader(status)
		_, _ = io.WriteString(w, `{"error":"`+code+`"}`)
	}
}

func signedInJar(t *testing.T) *StringCookieJar {
	t.Helper()
	jar, err := NewJarFromCookieHeader(`JSESSIONID="ajax:0000000000000000000"; li_at=marker`)
	require.NoError(t, err)
	return jar
}

func TestLinkTransportSendsTheRealRequestToTheGateway(t *testing.T) {
	release := make(chan struct{})
	gateway := newFakeGateway(t, func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/plain")
		w.Header().Set("X-Upstream", "yes")
		relayed(w)
		w.WriteHeader(http.StatusCreated)
		_, _ = io.WriteString(w, "first\n")
		w.(http.Flusher).Flush()
		<-release
		_, _ = io.WriteString(w, "second\n")
	})
	client := &http.Client{Transport: NewLinkTransport(gateway.URL, "login-credential")}

	target := "https://www.linkedin.com/voyager/api/messaging?a=1&q=(b:c)"
	req, err := http.NewRequestWithContext(context.Background(), http.MethodPost, target, strings.NewReader("hello body"))
	require.NoError(t, err)
	req.Header.Set("Csrf-Token", "ajax:0000000000000000000")
	req.Header.Set("Cookie", "JSESSIONID=marker")
	// The bridge must not be able to steer the gateway with its own headers.
	req.Header.Set("X-Link-Login", "forged")
	req.Header.Set("X-Link-Head-Timeout", "1")

	resp, err := client.Do(req)
	require.NoError(t, err)
	defer resp.Body.Close()
	assert.Equal(t, http.StatusCreated, resp.StatusCode)
	assert.Equal(t, "yes", resp.Header.Get("X-Upstream"))
	assert.Empty(t, resp.Header.Values("X-Link-Upstream"), "the mark stays in the transport")
	assert.Equal(t, target, resp.Request.URL.String())

	// The first chunk arrives while the gateway still holds the second one,
	// so the answer streams.
	reader := bufio.NewReader(resp.Body)
	first := make(chan string, 1)
	go func() {
		line, _ := reader.ReadString('\n')
		first <- line
	}()
	select {
	case line := <-first:
		assert.Equal(t, "first\n", line)
	case <-time.After(5 * time.Second):
		close(release)
		t.Fatal("the first chunk did not stream before the end of the answer")
	}
	close(release)
	rest, err := io.ReadAll(reader)
	require.NoError(t, err)
	assert.Equal(t, "second\n", string(rest))

	calls := gateway.Calls()
	require.Len(t, calls, 1)
	call := calls[0]
	assert.Equal(t, http.MethodPost, call.Method)
	assert.Equal(t, "/v1/fetch", call.Path)
	assert.Equal(t, "hello body", call.Body)
	assert.Equal(t, []string{"login-credential"}, call.Header.Values("X-Link-Login"))
	assert.Equal(t, target, call.Header.Get("X-Link-Url"))
	assert.Empty(t, call.Header.Values("X-Link-Head-Timeout"))
	assert.Empty(t, call.Header.Values("X-Link-Idle-Timeout"))
	assert.Equal(t, "ajax:0000000000000000000", call.Header.Get("Csrf-Token"))
	assert.Equal(t, "JSESSIONID=marker", call.Header.Get("Cookie"))
	// The computer that makes the request sets the browser identity.
	assert.Empty(t, call.Header.Values("User-Agent"))
	for name := range call.Header {
		assert.False(t, strings.HasPrefix(strings.ToLower(name), "sec-ch-"), "client hint %s", name)
	}
}

func TestLinkTransportSendsTheMethodAndQueryOfAuthedRequests(t *testing.T) {
	gateway := newFakeGateway(t, func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		relayed(w)
		_, _ = io.WriteString(w, `{"miniProfile":{"firstName":"Hana","lastName":"Lin","entityUrn":"urn:li:fs_miniProfile:ABC"}}`)
	})
	client := NewClient(context.Background(), NewURN(""), signedInJar(t), NewLinkTransport(gateway.URL, "login-credential"), "", "", "", Handlers{})
	profile, err := client.GetCurrentUserProfile(context.Background())
	require.NoError(t, err)
	assert.Equal(t, "Hana", profile.MiniProfile.FirstName)

	calls := gateway.Calls()
	require.Len(t, calls, 1)
	assert.Equal(t, http.MethodGet, calls[0].Method)
	assert.Equal(t, linkedInVoyagerCommonMeURL, calls[0].Header.Get("X-Link-Url"))
	assert.NotEmpty(t, calls[0].Header.Get("Csrf-Token"))
	assert.Contains(t, calls[0].Header.Get("Cookie"), "JSESSIONID=")
	assert.Empty(t, calls[0].Header.Values("User-Agent"))
}

func TestLinkTransportTurnsGatewayRefusalsIntoTransportErrors(t *testing.T) {
	for _, tc := range []struct {
		status    int
		code      string
		wantCode  string
		maybeSent bool
	}{
		{http.StatusServiceUnavailable, "device_offline", "device_offline", false},
		{http.StatusBadGateway, "tunnel_lost", "tunnel_lost", true},
		{http.StatusBadGateway, "not_allowed", "not_allowed", false},
		{http.StatusBadGateway, "dns_failed", "dns_failed", false},
		{http.StatusBadGateway, "timed_out", "timed_out", true},
		{http.StatusGatewayTimeout, "timed_out", "timed_out", true},
		{http.StatusUnauthorized, "bad_login", "bad_login", false},
		{http.StatusBadGateway, "capped", "capped", false},
		// The program on the computer sends these two also when the
		// connection broke after the request went out.
		{http.StatusBadGateway, "unreachable", "unreachable", true},
		{http.StatusBadGateway, "tls_failed", "tls_failed", true},
		// Codes that the bridge does not know can mean that it left.
		{http.StatusBadGateway, "busy", "busy", true},
		{http.StatusBadGateway, "Not A Code!", "unknown", true},
	} {
		t.Run(tc.code, func(t *testing.T) {
			gateway := newFakeGateway(t, gatewayRefusal(tc.status, tc.code))
			req, err := http.NewRequest(http.MethodPost, "https://www.linkedin.com/voyager/api/x", strings.NewReader("{}"))
			require.NoError(t, err)
			resp, err := NewLinkTransport(gateway.URL, "login-credential").RoundTrip(req)
			assert.Nil(t, resp)
			linkErr, ok := AsLinkError(err)
			require.True(t, ok, "want a *LinkError, got %v", err)
			assert.Equal(t, tc.wantCode, linkErr.Code)
			assert.Equal(t, tc.status, linkErr.Status)
			assert.Equal(t, tc.maybeSent, linkErr.MaybeSent())
		})
	}
}

func TestLinkTransportPassesLinkedInErrorsThrough(t *testing.T) {
	// A 502 from LinkedIn itself carries the mark and no X-Link-Error. It
	// stays a response.
	gateway := newFakeGateway(t, func(w http.ResponseWriter, _ *http.Request) {
		relayed(w)
		w.WriteHeader(http.StatusBadGateway)
	})
	req, err := http.NewRequest(http.MethodGet, "https://www.linkedin.com/voyager/api/x", nil)
	require.NoError(t, err)
	resp, err := NewLinkTransport(gateway.URL, "login-credential").RoundTrip(req)
	require.NoError(t, err)
	defer resp.Body.Close()
	assert.Equal(t, http.StatusBadGateway, resp.StatusCode)
}

func TestLinkTransportTreatsAnUnmarkedAnswerAsUnknown(t *testing.T) {
	// Something other than the gateway answered (a proxy, a wrong port):
	// no X-Link-Error and no mark. The outcome is unknown, never a
	// LinkedIn answer, so a 200 is not a success and a 401 is not a
	// sign-out.
	for _, status := range []int{http.StatusOK, http.StatusUnauthorized, http.StatusBadGateway} {
		t.Run(strconv.Itoa(status), func(t *testing.T) {
			gateway := newFakeGateway(t, func(w http.ResponseWriter, _ *http.Request) {
				w.Header().Set("X-Link-Upstream", "yes")
				w.WriteHeader(status)
				_, _ = io.WriteString(w, `{}`)
			})
			req, err := http.NewRequest(http.MethodPost, "https://www.linkedin.com/voyager/api/x", strings.NewReader("{}"))
			require.NoError(t, err)
			resp, err := NewLinkTransport(gateway.URL, "login-credential").RoundTrip(req)
			assert.Nil(t, resp)
			linkErr, ok := AsLinkError(err)
			require.True(t, ok, "want a *LinkError, got %v", err)
			assert.Equal(t, LinkErrorUnknown, linkErr.Code)
			assert.Equal(t, status, linkErr.Status)
			assert.True(t, linkErr.MaybeSent())
		})
	}
}

// cutBodyGateway answers a marked 2xx head, sends part of a chunked body,
// and drops the connection, like a gateway whose tunnel broke after the head.
func cutBodyGateway(t *testing.T) *fakeGateway {
	t.Helper()
	return newFakeGateway(t, func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		relayed(w)
		w.WriteHeader(http.StatusOK)
		_, _ = io.WriteString(w, `{"miniProfile":{"firstName":"Ha`)
		w.(http.Flusher).Flush()
		conn, _, err := w.(http.Hijacker).Hijack()
		if err == nil {
			_ = conn.Close()
		}
	})
}

func TestLinkTransportCutBodyAfterTheHeadIsMaybeSent(t *testing.T) {
	gateway := cutBodyGateway(t)
	var signOuts atomic.Int32
	client := NewClient(context.Background(), NewURN(""), signedInJar(t), NewLinkTransport(gateway.URL, "login-credential"), "", "", "", Handlers{
		BadCredentials: func(context.Context, error) { signOuts.Add(1) },
	})
	_, err := client.GetCurrentUserProfile(context.Background())
	linkErr, ok := AsLinkError(err)
	require.True(t, ok, "want a *LinkError, got %v", err)
	assert.Equal(t, LinkErrorBodyCut, linkErr.Code)
	assert.Equal(t, http.StatusOK, linkErr.Status)
	assert.True(t, linkErr.MaybeSent(), "a cut body is never a certain failure")
	assert.False(t, linkErr.Retryable())
	assert.Zero(t, signOuts.Load())
	assert.Len(t, gateway.Calls(), 1, "a cut body never goes again")
}

func TestLinkTransportRefusesABadCredentialBeforeAnyRequest(t *testing.T) {
	gateway := newFakeGateway(t, func(w http.ResponseWriter, _ *http.Request) {
		t.Error("the gateway must not get a request")
	})
	for _, login := range []string{"line\nbreak", "cr\rhere", "tab\there", " lead", "trail ", "mid space", "del\x7f", "nul\x00", "caf\u00e9"} {
		t.Run(strconv.Quote(login), func(t *testing.T) {
			req, err := http.NewRequest(http.MethodGet, "https://www.linkedin.com/", nil)
			require.NoError(t, err)
			_, err = NewLinkTransport(gateway.URL, login).RoundTrip(req)
			linkErr, ok := AsLinkError(err)
			require.True(t, ok, "want a *LinkError, got %v", err)
			assert.Equal(t, LinkErrorInvalidLogin, linkErr.Code)
			assert.False(t, linkErr.MaybeSent())
			assert.False(t, linkErr.Retryable())
			assert.NotContains(t, err.Error(), strings.TrimSpace(login), "the error never echoes the credential")
		})
	}
}

func TestLinkGatewayURLPlainHTTPIsLoopbackOnly(t *testing.T) {
	for _, good := range []string{
		"http://127.0.0.1:8444", "http://127.5.6.7:8444", "http://localhost:8444", "http://LOCALHOST", "http://[::1]:8444",
		"https://gateway.example", "https://10.0.0.5:8444",
	} {
		_, err := ParseLinkGatewayURL(good)
		assert.NoError(t, err, good)
	}
	for _, bad := range []string{
		"http://10.0.0.5:8444", "http://gateway.example", "http://[::2]:8444", "http://0.0.0.0:8444", "http://localhost.example",
		"http://user@127.0.0.1", "ftp://127.0.0.1", "http://127.0.0.1/?q=1",
	} {
		_, err := ParseLinkGatewayURL(bad)
		assert.Error(t, err, bad)
	}
}

func TestLinkGatewayHeadWaitIsABackstopForTheHeadOnly(t *testing.T) {
	pool, ok := linkGatewayPool.(*http.Transport)
	require.True(t, ok)
	// Above the gateway's own typed timed_out (60 s + 10 s of slack).
	assert.Equal(t, 75*time.Second, pool.ResponseHeaderTimeout)

	// The same rule with a short wait: a late head is an error that can
	// mean the request left, and a slow body after the head is fine (the
	// realtime stream).
	short := pool.Clone()
	short.ResponseHeaderTimeout = 200 * time.Millisecond
	gateway := newFakeGateway(t, func(w http.ResponseWriter, r *http.Request) {
		if strings.HasSuffix(r.Header.Get("X-Link-Url"), "/late-head") {
			time.Sleep(600 * time.Millisecond)
		}
		relayed(w)
		w.WriteHeader(http.StatusOK)
		w.(http.Flusher).Flush()
		time.Sleep(600 * time.Millisecond)
		_, _ = io.WriteString(w, "event")
	})
	transport := NewLinkTransport(gateway.URL, "login-credential")
	transport.pool = short

	req, err := http.NewRequest(http.MethodGet, "https://realtime.www.linkedin.com/slow-body", nil)
	require.NoError(t, err)
	resp, err := transport.RoundTrip(req)
	require.NoError(t, err)
	body, err := io.ReadAll(resp.Body)
	require.NoError(t, err)
	_ = resp.Body.Close()
	assert.Equal(t, "event", string(body))

	req, err = http.NewRequest(http.MethodGet, "https://www.linkedin.com/late-head", nil)
	require.NoError(t, err)
	_, err = transport.RoundTrip(req)
	linkErr, ok := AsLinkError(err)
	require.True(t, ok, "want a *LinkError, got %v", err)
	assert.Equal(t, LinkErrorGatewayLost, linkErr.Code)
	assert.True(t, linkErr.MaybeSent())
}

func TestSafeRequestsRetryOnlyWhenNothingLeft(t *testing.T) {
	fastRetries(t)
	for _, tc := range []struct {
		name      string
		method    string
		code      string
		wantCalls int
		wantOK    bool
	}{
		// The first answer is the refusal, the second one a success.
		{"GET device_offline", http.MethodGet, "device_offline", 2, true},
		{"HEAD capped", http.MethodHead, "capped", 2, true},
		{"GET dns_failed", http.MethodGet, "dns_failed", 2, true},
		// Never for a write.
		{"POST device_offline", http.MethodPost, "device_offline", 1, false},
		{"PUT device_offline", http.MethodPut, "device_offline", 1, false},
		{"DELETE capped", http.MethodDelete, "capped", 1, false},
		// Never when the request can have left.
		{"GET tunnel_lost", http.MethodGet, "tunnel_lost", 1, false},
		{"GET unreachable", http.MethodGet, "unreachable", 1, false},
		{"GET timed_out", http.MethodGet, "timed_out", 1, false},
		// Never when the same refusal comes again.
		{"GET not_allowed", http.MethodGet, "not_allowed", 1, false},
		{"GET bad_login", http.MethodGet, "bad_login", 1, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var n atomic.Int32
			gateway := newFakeGateway(t, func(w http.ResponseWriter, r *http.Request) {
				if n.Add(1) == 1 {
					gatewayRefusal(http.StatusBadGateway, tc.code)(w, r)
					return
				}
				relayed(w)
				w.WriteHeader(http.StatusOK)
			})
			client := NewClient(context.Background(), NewURN(""), signedInJar(t), NewLinkTransport(gateway.URL, "login-credential"), "", "", "", Handlers{})
			resp, err := client.newAuthedRequest(tc.method, "https://www.linkedin.com/voyager/api/x").WithCSRF().Do(context.Background(), nil)
			assert.Len(t, gateway.Calls(), tc.wantCalls)
			if tc.wantOK {
				require.NoError(t, err)
				assert.Equal(t, http.StatusOK, resp.StatusCode)
			} else {
				linkErr, ok := AsLinkError(err)
				require.True(t, ok, "want a *LinkError, got %v", err)
				assert.Equal(t, tc.code, linkErr.Code)
			}
		})
	}

	// A refusal that does not clear stops after maxLinkRetries.
	gateway := newFakeGateway(t, gatewayRefusal(http.StatusServiceUnavailable, "device_offline"))
	client := NewClient(context.Background(), NewURN(""), signedInJar(t), NewLinkTransport(gateway.URL, "login-credential"), "", "", "", Handlers{})
	_, err := client.newAuthedRequest(http.MethodGet, "https://www.linkedin.com/voyager/api/x").Do(context.Background(), nil)
	linkErr, ok := AsLinkError(err)
	require.True(t, ok, "want a *LinkError, got %v", err)
	assert.Equal(t, LinkErrorDeviceOffline, linkErr.Code)
	assert.Len(t, gateway.Calls(), 1+maxLinkRetries)
}

func TestLinkTransportLimitsTheRequestsOfOneLogin(t *testing.T) {
	var inFlight, peak atomic.Int32
	release := make(chan struct{})
	gateway := newFakeGateway(t, func(w http.ResponseWriter, _ *http.Request) {
		now := inFlight.Add(1)
		for {
			old := peak.Load()
			if now <= old || peak.CompareAndSwap(old, now) {
				break
			}
		}
		<-release
		inFlight.Add(-1)
		relayed(w)
		w.WriteHeader(http.StatusOK)
		_, _ = io.WriteString(w, "ok")
	})
	var releaseOnce sync.Once
	letGo := func() { releaseOnce.Do(func() { close(release) }) }
	// Registered after the gateway, so a failed check does not hang its Close.
	t.Cleanup(letGo)
	// Two transports of one sign-in share the slots. A second sign-in has
	// its own.
	first := NewLinkTransport(gateway.URL, "limit-login-a")
	second := NewLinkTransport(gateway.URL, "limit-login-a")
	other := NewLinkTransport(gateway.URL, "limit-login-b")

	var wg sync.WaitGroup
	errs := make(chan error, 40)
	send := func(tr *LinkTransport) {
		defer wg.Done()
		req, _ := http.NewRequest(http.MethodGet, "https://www.linkedin.com/voyager/api/x", nil)
		resp, err := tr.RoundTrip(req)
		if err != nil {
			errs <- err
			return
		}
		_, _ = io.Copy(io.Discard, resp.Body)
		_ = resp.Body.Close()
	}
	for i := 0; i < 20; i++ {
		wg.Add(1)
		if i%2 == 0 {
			go send(first)
		} else {
			go send(second)
		}
	}
	require.Eventually(t, func() bool { return inFlight.Load() == linkSlotsPerLogin }, 5*time.Second, 10*time.Millisecond)
	time.Sleep(200 * time.Millisecond)
	assert.Equal(t, int32(linkSlotsPerLogin), inFlight.Load(), "the 13th request waits for a slot")

	// The other sign-in is not held up.
	wg.Add(1)
	go send(other)
	require.Eventually(t, func() bool { return inFlight.Load() == linkSlotsPerLogin+1 }, 5*time.Second, 10*time.Millisecond)

	letGo()
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Error(err)
	}
	assert.Equal(t, int32(linkSlotsPerLogin+1), peak.Load())

	// A request that waits past its context never leaves.
	block := make(chan struct{})
	slow := newFakeGateway(t, func(w http.ResponseWriter, _ *http.Request) {
		<-block
	})
	// Registered after the gateway, so it runs before the gateway closes.
	t.Cleanup(func() { close(block) })
	full := NewLinkTransport(slow.URL, "limit-login-c")
	for i := 0; i < linkSlotsPerLogin; i++ {
		go func() {
			req, _ := http.NewRequest(http.MethodGet, "https://www.linkedin.com/hold", nil)
			_, _ = full.RoundTrip(req)
		}()
	}
	require.Eventually(t, func() bool { return len(slow.Calls()) == linkSlotsPerLogin }, 5*time.Second, 10*time.Millisecond)
	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()
	req, _ := http.NewRequestWithContext(ctx, http.MethodGet, "https://www.linkedin.com/waits", nil)
	_, err := full.RoundTrip(req)
	assert.ErrorIs(t, err, context.DeadlineExceeded)
}

func TestLinkTransportGivesSlotsBack(t *testing.T) {
	gateway := newFakeGateway(t, func(w http.ResponseWriter, r *http.Request) {
		relayed(w)
		w.WriteHeader(http.StatusOK)
		if r.Method != http.MethodHead {
			_, _ = io.WriteString(w, "body")
		}
	})
	transport := NewLinkTransport(gateway.URL, "slots-back-login")
	slots := func() int { return heldSlots("slots-back-login") }
	do := func(method string) *http.Response {
		req, err := http.NewRequest(method, "https://www.linkedin.com/x", nil)
		require.NoError(t, err)
		resp, err := transport.RoundTrip(req)
		require.NoError(t, err)
		return resp
	}
	// A HEAD that nobody closes holds no slot.
	for i := 0; i < 2*linkSlotsPerLogin; i++ {
		do(http.MethodHead)
	}
	assert.Zero(t, slots())
	// A body read to the end gives its slot back, and so does Close.
	resp := do(http.MethodGet)
	assert.Equal(t, 1, slots())
	_, _ = io.ReadAll(resp.Body)
	assert.Zero(t, slots())
	resp = do(http.MethodGet)
	_ = resp.Body.Close()
	_ = resp.Body.Close()
	assert.Zero(t, slots())
	// A gateway refusal gives it back too.
	refusing := NewLinkTransport(newFakeGateway(t, gatewayRefusal(http.StatusServiceUnavailable, "device_offline")).URL, "slots-back-login")
	for i := 0; i < 2*linkSlotsPerLogin; i++ {
		req, _ := http.NewRequest(http.MethodPost, "https://www.linkedin.com/x", strings.NewReader("{}"))
		_, err := refusing.RoundTrip(req)
		require.Error(t, err)
	}
	assert.Zero(t, slots())
	assert.False(t, hasSlotsEntry("slots-back-login"), "no request holds a slot: the entry is gone")
}

// heldSlots is the number of slots of login that requests hold now.
func heldSlots(login string) int {
	linkSlotsMu.Lock()
	defer linkSlotsMu.Unlock()
	if slots := linkSlots[login]; slots != nil {
		return len(slots.sem)
	}
	return 0
}

func hasSlotsEntry(login string) bool {
	linkSlotsMu.Lock()
	defer linkSlotsMu.Unlock()
	_, ok := linkSlots[login]
	return ok
}

// Ended sign-ins leave no semaphore behind, and an entry that a request
// still uses stays, so a later request of the same credential shares it.
func TestLinkSlotsLiveOnlyWhileARequestUsesThem(t *testing.T) {
	release := make(chan struct{})
	gateway := newFakeGateway(t, func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("X-Link-Url") == "https://www.linkedin.com/hold" {
			<-release
		}
		relayed(w)
		w.WriteHeader(http.StatusOK)
		_, _ = io.WriteString(w, "ok")
	})
	var releaseOnce sync.Once
	letGo := func() { releaseOnce.Do(func() { close(release) }) }
	t.Cleanup(letGo)
	get := func(tr *LinkTransport, url string) error {
		req, _ := http.NewRequest(http.MethodGet, url, nil)
		resp, err := tr.RoundTrip(req)
		if err != nil {
			return err
		}
		_, _ = io.Copy(io.Discard, resp.Body)
		return resp.Body.Close()
	}

	// 200 sign-ins that each sent a request and ended keep no entry.
	for i := 0; i < 200; i++ {
		login := fmt.Sprintf("ended-login-%d", i)
		require.NoError(t, get(NewLinkTransport(gateway.URL, login), "https://www.linkedin.com/x"))
		require.False(t, hasSlotsEntry(login))
	}
	// A refused request (its context ended while it waited) keeps none either.
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	req, _ := http.NewRequestWithContext(ctx, http.MethodGet, "https://www.linkedin.com/x", nil)
	_, err := NewLinkTransport(gateway.URL, "cancelled-login").RoundTrip(req)
	require.Error(t, err)
	require.False(t, hasSlotsEntry("cancelled-login"))

	// While one request holds a slot, a new transport of the credential
	// shares the same semaphore: the cap still counts both.
	held := make(chan error, 1)
	go func() { held <- get(NewLinkTransport(gateway.URL, "live-login"), "https://www.linkedin.com/hold") }()
	require.Eventually(t, func() bool { return heldSlots("live-login") == 1 }, 5*time.Second, 10*time.Millisecond)
	linkSlotsMu.Lock()
	before := linkSlots["live-login"]
	linkSlotsMu.Unlock()
	require.NoError(t, get(NewLinkTransport(gateway.URL, "live-login"), "https://www.linkedin.com/x"))
	linkSlotsMu.Lock()
	after := linkSlots["live-login"]
	linkSlotsMu.Unlock()
	assert.Same(t, before, after, "the entry stays while a request uses it")
	letGo()
	require.NoError(t, <-held)
	assert.False(t, hasSlotsEntry("live-login"))
}

func TestLinkTransportRefusesWithoutGatewayOrCredential(t *testing.T) {
	gateway := newFakeGateway(t, func(w http.ResponseWriter, _ *http.Request) {
		t.Error("the gateway must not get a request")
	})
	down := httptest.NewServer(http.NotFoundHandler())
	downURL := down.URL
	down.Close()

	for _, tc := range []struct {
		name      string
		transport *LinkTransport
		target    string
		wantCode  string
	}{
		{"no gateway", NewLinkTransport("", "login-credential"), "https://www.linkedin.com/", LinkErrorNoGateway},
		{"bad gateway URL", NewLinkTransport("ftp://gateway", "login-credential"), "https://www.linkedin.com/", LinkErrorNoGateway},
		{"no credential", NewLinkTransport(gateway.URL, ""), "https://www.linkedin.com/", LinkErrorNoLogin},
		{"plain http", NewLinkTransport(gateway.URL, "login-credential"), "http://www.linkedin.com/", LinkErrorNotHTTPS},
		{"gateway down", NewLinkTransport(downURL, "login-credential"), "https://www.linkedin.com/", LinkErrorGatewayDown},
	} {
		t.Run(tc.name, func(t *testing.T) {
			req, err := http.NewRequest(http.MethodGet, tc.target, nil)
			require.NoError(t, err)
			_, err = tc.transport.RoundTrip(req)
			linkErr, ok := AsLinkError(err)
			require.True(t, ok, "want a *LinkError, got %v", err)
			assert.Equal(t, tc.wantCode, linkErr.Code)
			assert.False(t, linkErr.MaybeSent())
		})
	}
}

func TestClientsWithoutTransportNeverLeave(t *testing.T) {
	client := NewClient(context.Background(), NewURN(""), signedInJar(t), nil, "", "", "", Handlers{})
	_, err := client.GetCurrentUserProfile(context.Background())
	linkErr, ok := AsLinkError(err)
	require.True(t, ok, "want a *LinkError, got %v", err)
	assert.Equal(t, LinkErrorNoGateway, linkErr.Code)

	_, err = NewPasswordLoginClient(nil).Login(context.Background(), "hana@northwind.example", "password")
	var loginErr *PasswordLoginError
	require.ErrorAs(t, err, &loginErr)
	assert.Equal(t, PasswordLoginUnavailable, loginErr.Kind)
	linkErr, ok = AsLinkError(err)
	require.True(t, ok, "want a *LinkError in the chain, got %v", err)
	assert.Equal(t, LinkErrorNoGateway, linkErr.Code)
}

func TestGatewayErrorsAreNeverASignOut(t *testing.T) {
	for _, tc := range []struct {
		status int
		code   string
	}{
		{http.StatusUnauthorized, "bad_login"},
		{http.StatusServiceUnavailable, "device_offline"},
		{http.StatusBadGateway, "tunnel_lost"},
		{http.StatusBadGateway, "unreachable"},
		{http.StatusGatewayTimeout, "timed_out"},
	} {
		t.Run(tc.code, func(t *testing.T) {
			fastRetries(t)
			gateway := newFakeGateway(t, gatewayRefusal(tc.status, tc.code))
			var signOuts atomic.Int32
			client := NewClient(context.Background(), NewURN(""), signedInJar(t), NewLinkTransport(gateway.URL, "login-credential"), "", "", "", Handlers{
				BadCredentials: func(context.Context, error) { signOuts.Add(1) },
			})
			_, err := client.GetCurrentUserProfile(context.Background())
			linkErr, ok := AsLinkError(err)
			require.True(t, ok, "want a *LinkError, got %v", err)
			assert.Equal(t, tc.code, linkErr.Code)
			assert.Zero(t, signOuts.Load(), "a gateway error must not sign the login out")
			assert.True(t, client.IsLoggedIn())
			// A gateway error returns at once, except a GET that provably
			// never left, for a cause that can clear.
			wantCalls := 1
			if linkErr.Retryable() {
				wantCalls += maxLinkRetries
			}
			assert.Len(t, gateway.Calls(), wantCalls)
		})
	}

	// The same request with a real 401 from LinkedIn is a sign-out, so the
	// check above can see one.
	gateway := newFakeGateway(t, func(w http.ResponseWriter, _ *http.Request) {
		relayed(w)
		w.WriteHeader(http.StatusUnauthorized)
	})
	var signOuts atomic.Int32
	client := NewClient(context.Background(), NewURN(""), signedInJar(t), NewLinkTransport(gateway.URL, "login-credential"), "", "", "", Handlers{
		BadCredentials: func(context.Context, error) { signOuts.Add(1) },
	})
	_, err := client.GetCurrentUserProfile(context.Background())
	require.Error(t, err)
	assert.Equal(t, int32(1), signOuts.Load())
	assert.False(t, client.IsLoggedIn())
}

func TestRealtimeGatewayErrorIsATransientDisconnect(t *testing.T) {
	// 401 with X-Link-Error is the gateway refusing the credential. A 401
	// from LinkedIn on this URL signs the login out, so this is the case
	// that must stay apart.
	gateway := newFakeGateway(t, gatewayRefusal(http.StatusUnauthorized, "bad_login"))
	var signOuts atomic.Int32
	disconnects := make(chan error, 4)
	client := NewClient(context.Background(), NewURN("ABC"), signedInJar(t), NewLinkTransport(gateway.URL, "login-credential"), "", "", "", Handlers{
		BadCredentials: func(context.Context, error) { signOuts.Add(1) },
		TransientDisconnect: func(_ context.Context, err error) {
			select {
			case disconnects <- err:
			default:
			}
		},
	})
	require.NoError(t, client.RealtimeConnect(context.Background()))
	defer client.RealtimeDisconnect()

	select {
	case err := <-disconnects:
		linkErr, ok := AsLinkError(err)
		require.True(t, ok, "want a *LinkError, got %v", err)
		assert.Equal(t, "bad_login", linkErr.Code)
	case <-time.After(10 * time.Second):
		t.Fatal("no transient disconnect")
	}
	assert.Zero(t, signOuts.Load())
	assert.True(t, client.IsLoggedIn())

	calls := gateway.Calls()
	require.NotEmpty(t, calls)
	assert.Equal(t, linkedInRealtimeConnectURL+"?rc=1", calls[0].Header.Get("X-Link-Url"))
	assert.Equal(t, "600", calls[0].Header.Get("X-Link-Idle-Timeout"))
}

// TestNoDirectPathToLinkedIn reads the sources of the bridge. Every request
// must go through LinkTransport, so no other code may build a transport or a
// client, use a default client, or dial a connection.
func TestNoDirectPathToLinkedIn(t *testing.T) {
	forbidden := regexp.MustCompile(`http\.DefaultTransport|http\.DefaultClient|http\.(Get|Head|Post|PostForm)\(|http\.Transport\{|GetHTTPClientSettings|ProxyFromEnvironment|net\.Dial|net\.Dialer|tls\.Dial|websocket|ws(s)?://`)
	// An http.Client value: a literal, new(http.Client), or a variable. A
	// *http.Client in a type is fine; something must build the value.
	clientValue := regexp.MustCompile(`(^|[^*])http\.Client\b`)
	// The pool to the gateway is the one allowed transport.
	allowed := map[string]bool{filepath.Join("..", "linkedingo", "linktransport.go"): true}
	// The two guarded places that build a client, each once: both put a
	// LinkTransport (or the refusing one) in it.
	clientSites := map[string]int{
		filepath.Join("..", "linkedingo", "client.go"): 1, // NewClient
		filepath.Join("..", "linkedingo", "login.go"):  1, // newPasswordLoginClient
	}
	var checked int
	for _, dir := range []string{filepath.Join("..", "linkedingo"), filepath.Join("..", "connector"), filepath.Join("..", "..", "cmd")} {
		err := filepath.WalkDir(dir, func(path string, d os.DirEntry, err error) error {
			if err != nil || d.IsDir() || !strings.HasSuffix(path, ".go") || strings.HasSuffix(path, "_test.go") || allowed[path] {
				return err
			}
			data, err := os.ReadFile(path)
			if err != nil {
				return err
			}
			checked++
			var clients int
			for i, line := range strings.Split(string(data), "\n") {
				code, _, _ := strings.Cut(line, "//")
				if forbidden.MatchString(line) {
					t.Errorf("%s:%d: a direct network path: %s", path, i+1, strings.TrimSpace(line))
				}
				if clientValue.MatchString(code) {
					clients++
					if clients > clientSites[path] {
						t.Errorf("%s:%d: an http.Client outside the guarded places: %s", path, i+1, strings.TrimSpace(line))
					}
				}
			}
			if want := clientSites[path]; clients < want {
				t.Errorf("%s: want %d guarded http.Client, found %d (update this test)", path, want, clients)
			}
			return nil
		})
		require.NoError(t, err)
	}
	assert.Greater(t, checked, 20)
}

func TestMediaHeadThatTheLinkCannotCarryGivesEmptyInfo(t *testing.T) {
	fastRetries(t)
	for _, code := range []string{"device_offline", "not_allowed", "tunnel_lost"} {
		t.Run(code, func(t *testing.T) {
			gateway := newFakeGateway(t, gatewayRefusal(http.StatusBadGateway, code))
			client := NewClient(context.Background(), NewURN(""), signedInJar(t), NewLinkTransport(gateway.URL, "login-credential"), "", "", "", Handlers{})
			info, filename, err := client.GetAudioFileInfo(context.Background(), &AudioMetadata{URL: "https://dms.licdn.com/playlist/voice"})
			require.NoError(t, err, "a failed HEAD must not drop the message")
			assert.Equal(t, "voice_message", filename)
			assert.Empty(t, info.MimeType)
			assert.Zero(t, info.Size)
			require.NotEmpty(t, gateway.Calls())
			assert.Equal(t, http.MethodHead, gateway.Calls()[0].Method)
		})
	}
	// A real answer of LinkedIn still fills the info in.
	gateway := newFakeGateway(t, func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "audio/mp4")
		relayed(w)
		w.WriteHeader(http.StatusOK)
	})
	client := NewClient(context.Background(), NewURN(""), signedInJar(t), NewLinkTransport(gateway.URL, "login-credential"), "", "", "", Handlers{})
	info, _, err := client.GetAudioFileInfo(context.Background(), &AudioMetadata{URL: "https://dms.licdn.com/playlist/voice"})
	require.NoError(t, err)
	assert.Equal(t, "audio/mp4", info.MimeType)
}
