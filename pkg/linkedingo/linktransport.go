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

// Every LinkedIn request goes through CommSync Link: the bridge sends it to
// the link gateway, and the person's own computer sends it to LinkedIn. The
// transport lives in the shared module github.com/havenms/bridge-linktransport,
// which every CommSync bridge uses. This file keeps the names that the rest
// of the bridge calls, so the switch to the module changed no behavior.
//
// This is the only file in pkg/linkedingo, pkg/connector, and cmd that may
// name a network transport (see TestNoDirectPathToLinkedIn).

import (
	"context"
	"net/http"
	"net/url"

	linktransport "github.com/havenms/bridge-linktransport"
)

// LinkError is a request that the link gateway could not carry. It is a
// transport error, never an answer of LinkedIn, so it can never sign anyone
// out.
type LinkError = linktransport.Error

// LinkTransport is an http.RoundTripper that sends every request through the
// link gateway.
type LinkTransport = linktransport.Transport

// LinkPresence is the state of the computer that holds a login, from the
// gateway's presence stream (LinkTransport.Presence and OnlineEdges).
type LinkPresence = linktransport.Presence

// The codes of a LinkError. The gateway and the computer send other codes in
// the `X-Link-Error` header.
const (
	LinkErrorNoGateway     = linktransport.CodeNoGateway
	LinkErrorNoLogin       = linktransport.CodeNoLogin
	LinkErrorInvalidLogin  = linktransport.CodeInvalidLogin
	LinkErrorNotHTTPS      = linktransport.CodeNotHTTPS
	LinkErrorGatewayDown   = linktransport.CodeGatewayDown
	LinkErrorGatewayLost   = linktransport.CodeGatewayLost
	LinkErrorDeviceOffline = linktransport.CodeDeviceOffline
	LinkErrorTunnelLost    = linktransport.CodeTunnelLost
	LinkErrorBodyCut       = linktransport.CodeBodyCut
	LinkErrorUnknown       = linktransport.CodeUnknown
)

// AsLinkError finds a *LinkError in the chain of err.
func AsLinkError(err error) (*LinkError, bool) {
	return linktransport.AsError(err)
}

// NewLinkTransport returns the transport for one sign-in. With no gateway or
// no credential, it refuses every request with a LinkError.
func NewLinkTransport(gatewayURL, login string) *LinkTransport {
	return linktransport.New(gatewayURL, login)
}

// ParseLinkGatewayURL checks the gateway URL of the bridge config.
func ParseLinkGatewayURL(gatewayURL string) (*url.URL, error) {
	return linktransport.ParseGatewayURL(gatewayURL)
}

// withLinkIdleTimeout asks the computer to wait up to seconds between two
// pieces of the answer, for a long stream such as the realtime feed.
func withLinkIdleTimeout(ctx context.Context, seconds int) context.Context {
	return linktransport.WithIdleTimeout(ctx, seconds)
}

// refusingTransport is the transport of a client with no transport: it
// refuses every request, so a client can never reach LinkedIn directly.
var refusingTransport http.RoundTripper = linktransport.Refusing
