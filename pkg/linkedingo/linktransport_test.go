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
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// The tests in this file use a fake link gateway on loopback. No test
// contacts LinkedIn or any other outside host. The transport itself is tested
// in github.com/havenms/bridge-linktransport; these tests cover how the
// LinkedIn client uses it.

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
