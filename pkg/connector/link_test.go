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

package connector

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"regexp"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"maunium.net/go/mautrix"
	"maunium.net/go/mautrix/bridgev2"
	"maunium.net/go/mautrix/bridgev2/database"
	"maunium.net/go/mautrix/event"
	"maunium.net/go/mautrix/id"

	"go.mau.fi/mautrix-linkedin/pkg/linkedingo"
)

// The tests in this file use a fake link gateway on loopback. No test
// contacts LinkedIn or any other outside host.

type gatewayRecorder struct {
	mu    sync.Mutex
	calls []http.Header
}

func (g *gatewayRecorder) headers() []http.Header {
	g.mu.Lock()
	defer g.mu.Unlock()
	return append([]http.Header(nil), g.calls...)
}

// offlineGateway answers every request like a gateway with no computer online.
func offlineGateway(t *testing.T) (*httptest.Server, *gatewayRecorder) {
	t.Helper()
	rec := &gatewayRecorder{}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		rec.mu.Lock()
		rec.calls = append(rec.calls, r.Header.Clone())
		rec.mu.Unlock()
		w.Header().Set("X-Link-Error", "device_offline")
		w.WriteHeader(http.StatusServiceUnavailable)
	}))
	t.Cleanup(srv.Close)
	return srv, rec
}

func linkErrorCode(t *testing.T, err error) string {
	t.Helper()
	var respErr mautrix.RespError
	require.ErrorAs(t, err, &respErr)
	assert.Equal(t, ErrLinkUnavailable.ErrCode, respErr.ErrCode)
	code, _ := respErr.ExtraData[LinkErrorExtraField].(string)
	return code
}

func TestPasswordLoginGoesThroughTheLinkGateway(t *testing.T) {
	gateway, rec := offlineGateway(t)
	p := newPasswordLogin(nil, &LinkedInConnector{Config: Config{LinkGatewayURL: gateway.URL}})
	defer p.Cancel()
	var clientHTTPCalls int
	// A client-side transport (client_http) must stay unused.
	_, err := p.StartWithParams(context.Background(), bridgev2.LoginStartParams{HTTP: roundTripperFunc(func(req *http.Request) (*http.Response, error) {
		clientHTTPCalls++
		return &http.Response{StatusCode: http.StatusOK, Header: http.Header{}, Body: http.NoBody, Request: req}, nil
	})})
	require.NoError(t, err)

	step, err := p.SubmitUserInput(context.Background(), map[string]string{
		"identifier":   "hana@northwind.example",
		"password":     "sentinel",
		LinkLoginField: "login-credential",
	})
	assert.Nil(t, step)
	require.ErrorIs(t, err, ErrLinkUnavailable)
	assert.NotErrorIs(t, err, ErrLoginBadCookies)
	assert.Equal(t, "device_offline", linkErrorCode(t, err))
	assert.Zero(t, clientHTTPCalls)

	calls := rec.headers()
	require.Len(t, calls, 1)
	assert.Equal(t, "login-credential", calls[0].Get("X-Link-Login"))
	assert.Equal(t, "https://www.linkedin.com/login", calls[0].Get("X-Link-Url"))
}

func TestPasswordLoginWithoutCredentialNeverLeaves(t *testing.T) {
	gateway, rec := offlineGateway(t)
	p := newPasswordLogin(nil, &LinkedInConnector{Config: Config{LinkGatewayURL: gateway.URL}})
	defer p.Cancel()
	_, err := p.SubmitUserInput(context.Background(), map[string]string{"identifier": "hana@northwind.example", "password": "sentinel"})
	require.ErrorIs(t, err, ErrLinkUnavailable)
	assert.Equal(t, linkedingo.LinkErrorNoLogin, linkErrorCode(t, err))
	assert.Empty(t, rec.headers())
}

func TestPasswordLoginRegionLockedIsNotRetried(t *testing.T) {
	p := newPasswordLogin(nil, nil)
	defer p.Cancel()
	var logins int
	p.login = func(context.Context, string, string) (*linkedingo.PasswordLoginSession, error) {
		logins++
		return nil, &linkedingo.PasswordLoginError{Kind: linkedingo.PasswordLoginRegionLocked, Stage: "bootstrap"}
	}
	step, err := p.SubmitUserInput(context.Background(), map[string]string{"identifier": "hana@northwind.example", "password": "sentinel"})
	require.NoError(t, err)
	assert.Equal(t, PasswordLoginFallbackStepID, step.StepID)
	assert.Equal(t, 1, logins)
}

func TestCookieLoginGoesThroughTheLinkGateway(t *testing.T) {
	gateway, rec := offlineGateway(t)
	c := &CookieLogin{main: &LinkedInConnector{Config: Config{LinkGatewayURL: gateway.URL}}}
	step, err := c.SubmitCookies(context.Background(), map[string]string{
		CookieLoginCookieHeaderField:    `JSESSIONID="ajax:0000000000000000000"; li_at=marker`,
		CookieLoginXLITrackField:        `{"clientVersion":"1"}`,
		CookieLoginXLIPageInstanceField: "urn:li:page:x",
		LinkLoginField:                  "login-credential",
	})
	assert.Nil(t, step)
	require.ErrorIs(t, err, ErrLinkUnavailable)
	assert.NotErrorIs(t, err, ErrLoginBadCookies)
	assert.Equal(t, "device_offline", linkErrorCode(t, err))

	// The session check is a GET, and device_offline proves that nothing
	// left, so it tries again a few times. Every try is the same request.
	calls := rec.headers()
	require.NotEmpty(t, calls)
	for _, call := range calls {
		assert.Equal(t, "login-credential", call.Get("X-Link-Login"))
		assert.Equal(t, "https://www.linkedin.com/voyager/api/me", call.Get("X-Link-Url"))
		assert.Empty(t, call.Values("User-Agent"))
		assert.Equal(t, []string{`JSESSIONID="ajax:0000000000000000000"; li_at=marker`}, call.Values("Cookie"), "a retry sends the cookies once")
	}
}

func TestPasswordFallbackKeepsTheCredential(t *testing.T) {
	p := newPasswordLogin(nil, &LinkedInConnector{})
	defer p.Cancel()
	p.login = func(context.Context, string, string) (*linkedingo.PasswordLoginSession, error) {
		return nil, &linkedingo.PasswordLoginError{Kind: linkedingo.PasswordLoginChallenge, Stage: "authenticate"}
	}
	_, err := p.SubmitUserInput(context.Background(), map[string]string{"identifier": "hana@northwind.example", "password": "sentinel", LinkLoginField: "login-credential"})
	require.NoError(t, err)
	require.NotNil(t, p.browser)
	assert.Equal(t, "login-credential", p.browser.linkLogin)
}

func TestLinkErrorsAreNeverMappedToASignOut(t *testing.T) {
	offline := &linkedingo.LinkError{Code: "device_offline", Status: http.StatusServiceUnavailable}
	refused := &linkedingo.LinkError{Code: "bad_login", Status: http.StatusUnauthorized}
	lost := &linkedingo.LinkError{Code: "tunnel_lost", Status: http.StatusBadGateway}

	for _, linkErr := range []*linkedingo.LinkError{offline, refused, lost} {
		var status bridgev2.MessageStatus
		require.ErrorAs(t, wrapLinkedInError(linkErr), &status)
		assert.NotEqual(t, "not logged in to LinkedIn", status.Message)
		assert.Equal(t, !linkErr.MaybeSent(), status.IsCertain, linkErr.Code)

		err := wrapLinkedInLoginError(linkErr)
		assert.ErrorIs(t, err, ErrLinkUnavailable)
		assert.NotErrorIs(t, err, ErrLoginBadCookies)
		assert.Equal(t, linkErr.Code, linkErrorCode(t, err))

		err = wrapLinkedInRespError(linkErr)
		assert.Equal(t, linkErr.Code, linkErrorCode(t, err))
	}
	// A message that never left is certain. One that may have left is not.
	// (Before this check, see TestLinkSendStatusMeetsTheCommSyncContract.)
	var status bridgev2.MessageStatus
	require.ErrorAs(t, wrapLinkedInError(offline), &status)
	assert.True(t, status.IsCertain)
	require.ErrorAs(t, wrapLinkedInError(lost), &status)
	assert.False(t, status.IsCertain)
}

func TestConfigRejectsABadGatewayURL(t *testing.T) {
	for _, bad := range []string{"127.0.0.1:8444", "ftp://gateway", "http://", "http://gateway/?a=1", "http://gateway:8444", "http://10.0.0.5:8444"} {
		c := Config{LinkGatewayURL: bad}
		assert.Error(t, c.PostProcess(), bad)
	}
	for _, good := range []string{"http://127.0.0.1:8444", "http://localhost:8444", "http://[::1]:8444", "https://gateway.example"} {
		c := Config{LinkGatewayURL: good}
		assert.NoError(t, c.PostProcess(), good)
	}
	c := Config{}
	assert.NoError(t, c.PostProcess())
}

// relayedGateway answers every request with a marked LinkedIn answer.
func relayedGateway(t *testing.T, body string) (*httptest.Server, *gatewayRecorder) {
	t.Helper()
	rec := &gatewayRecorder{}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		rec.mu.Lock()
		rec.calls = append(rec.calls, r.Header.Clone())
		rec.mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("X-Link-Upstream", "1")
		_, _ = io.WriteString(w, body)
	}))
	t.Cleanup(srv.Close)
	return srv, rec
}

const profileBody = `{"miniProfile":{"firstName":"Hana","lastName":"Lin","entityUrn":"urn:li:fs_miniProfile:ABC"}}`

func storedLogin(t *testing.T, meta *UserLoginMetadata) *bridgev2.UserLogin {
	t.Helper()
	return &bridgev2.UserLogin{UserLogin: &database.UserLogin{ID: "ABC", Metadata: meta}}
}

func signedInJar(t *testing.T) *linkedingo.StringCookieJar {
	t.Helper()
	jar, err := linkedingo.NewJarFromCookieHeader(`JSESSIONID="ajax:0000000000000000000"; li_at=marker`)
	require.NoError(t, err)
	return jar
}

func TestRestartedClientUsesTheStoredCredential(t *testing.T) {
	gateway, rec := relayedGateway(t, profileBody)
	lc := &LinkedInConnector{Config: Config{LinkGatewayURL: gateway.URL}}
	client := NewLinkedInClient(context.Background(), lc, storedLogin(t, &UserLoginMetadata{Cookies: signedInJar(t), LinkLogin: "stored-credential"}))
	_, err := client.client.GetCurrentUserProfile(context.Background())
	require.NoError(t, err)
	calls := rec.headers()
	require.Len(t, calls, 1)
	assert.Equal(t, []string{"stored-credential"}, calls[0].Values("X-Link-Login"))
}

func TestTheSavedLoginKeepsTheCredentialAcrossARestart(t *testing.T) {
	// The metadata that a finished sign-in saves, through the JSON that the
	// database stores, into the client that a restart builds.
	meta := newUserLoginMetadata(signedInJar(t), "urn:li:page:x", `{"clientVersion":"1"}`, http.Header{}, "signin-credential")
	assert.Equal(t, "signin-credential", meta.LinkLogin)
	stored, err := json.Marshal(meta)
	require.NoError(t, err)
	var loaded UserLoginMetadata
	require.NoError(t, json.Unmarshal(stored, &loaded))
	assert.Equal(t, "signin-credential", loaded.LinkLogin)

	gateway, rec := relayedGateway(t, profileBody)
	lc := &LinkedInConnector{Config: Config{LinkGatewayURL: gateway.URL}}
	client := NewLinkedInClient(context.Background(), lc, storedLogin(t, &loaded))
	_, err = client.client.GetCurrentUserProfile(context.Background())
	require.NoError(t, err)
	calls := rec.headers()
	require.Len(t, calls, 1)
	assert.Equal(t, []string{"signin-credential"}, calls[0].Values("X-Link-Login"))
}

func TestLinkSendStatusMeetsTheCommSyncContract(t *testing.T) {
	// CommSync reads a send status through BridgeNetwork.linkRefusal:
	// reason device_offline, or a message that matches one of these.
	unavailable := regexp.MustCompile(`(?i)commsync link unavailable`)
	interrupted := regexp.MustCompile(`(?i)commsync link interrupted`)
	assert.Equal(t, "COM.COMMSYNC.LINK_UNAVAILABLE", ErrLinkUnavailable.ErrCode)

	for _, tc := range []struct {
		code       string
		wantReason event.MessageStatusReason
		certain    bool
	}{
		{"device_offline", "device_offline", true},
		{"gateway_unreachable", event.MessageStatusNetworkError, true},
		{"not_allowed", event.MessageStatusNetworkError, true},
		{"capped", event.MessageStatusNetworkError, true},
		{"tunnel_lost", event.MessageStatusNetworkError, false},
		{"unreachable", event.MessageStatusNetworkError, false},
		{"tls_failed", event.MessageStatusNetworkError, false},
		{"timed_out", event.MessageStatusNetworkError, false},
		{"body_cut", event.MessageStatusNetworkError, false},
		{"unknown", event.MessageStatusNetworkError, false},
	} {
		t.Run(tc.code, func(t *testing.T) {
			var status bridgev2.MessageStatus
			require.ErrorAs(t, wrapLinkedInError(&linkedingo.LinkError{Code: tc.code}), &status)
			mss := status.ToMSSEvent(&bridgev2.MessageStatusEventInfo{})
			assert.Equal(t, event.MessageStatusFail, mss.Status, "never a status that invites a retry")
			assert.Equal(t, tc.wantReason, mss.Reason)
			assert.Equal(t, tc.certain, status.IsCertain)
			if tc.certain {
				assert.Regexp(t, unavailable, mss.Message)
				assert.NotRegexp(t, interrupted, mss.Message)
			} else {
				assert.Regexp(t, interrupted, mss.Message)
				assert.NotRegexp(t, unavailable, mss.Message)
			}
			assert.NotRegexp(t, regexp.MustCompile(`(?i)not logged in|logged out`), mss.Message)
		})
	}
}

func TestACutAnswerIsAnInterruptedSend(t *testing.T) {
	// The gateway sends a 2xx head, then the tunnel breaks in the body.
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		w.Header().Set("X-Link-Upstream", "1")
		w.WriteHeader(http.StatusOK)
		_, _ = io.WriteString(w, `{"value":{"entityUr`)
		w.(http.Flusher).Flush()
		if conn, _, err := w.(http.Hijacker).Hijack(); err == nil {
			_ = conn.Close()
		}
	}))
	t.Cleanup(srv.Close)
	lc := &LinkedInConnector{Config: Config{LinkGatewayURL: srv.URL}}
	client := NewLinkedInClient(context.Background(), lc, storedLogin(t, &UserLoginMetadata{Cookies: signedInJar(t), LinkLogin: "login-credential"}))
	_, err := client.client.GetCurrentUserProfile(context.Background())
	require.Error(t, err)
	var status bridgev2.MessageStatus
	require.ErrorAs(t, wrapLinkedInError(err), &status)
	assert.False(t, status.IsCertain)
	assert.Regexp(t, regexp.MustCompile(`(?i)commsync link interrupted`), status.Message)
}

// uploadIntent is a Matrix intent that only uploads media, into nothing.
type uploadIntent struct {
	bridgev2.MatrixAPI
}

func (uploadIntent) UploadMediaStream(_ context.Context, _ id.RoomID, _ int64, _ bool, cb bridgev2.FileStreamCallback) (id.ContentURIString, *event.EncryptedFileInfo, error) {
	_, err := cb(io.Discard)
	if err != nil {
		return "", nil, err
	}
	return "mxc://example/media", nil, nil
}

func TestExternalMediaThatTheLinkCannotFetchKeepsTheMessage(t *testing.T) {
	gateway, _ := offlineGateway(t)
	lc := &LinkedInConnector{Config: Config{LinkGatewayURL: gateway.URL}}
	client := NewLinkedInClient(context.Background(), lc, storedLogin(t, &UserLoginMetadata{Cookies: signedInJar(t), LinkLogin: "login-credential"}))
	portal := &bridgev2.Portal{Portal: &database.Portal{}}
	media := &linkedingo.ExternalMedia{Title: "Thumbs up", Media: linkedingo.ExternalProxyImage{URL: "https://media.gif.example/thumbs.gif"}}
	part, err := client.convertExternalMediaToMatrix(context.Background(), portal, uploadIntent{}, media)
	require.NoError(t, err)
	require.NotNil(t, part)
	assert.Equal(t, event.MsgText, part.Content.MsgType)
	assert.Equal(t, "GIF: Thumbs up", part.Content.Body)
}
