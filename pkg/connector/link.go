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

// CommSync: every LinkedIn request of a sign-in goes through the link gateway
// with the link credential of that sign-in (see linkedingo/linktransport.go).
//
// The credential comes with the first answer of a sign-in, in the extra field
// LinkLoginField: next to "identifier" and "password" in the password flow,
// and next to the cookie fields in the cookie flow. The sign-in keeps it in
// memory until LinkedIn accepts the sign-in. Then the login metadata stores it
// (UserLoginMetadata.LinkLogin), so the client has it after a restart.

import (
	"net/http"

	"maunium.net/go/mautrix/bridgev2"
	"maunium.net/go/mautrix/event"

	"go.mau.fi/mautrix-linkedin/pkg/linkedingo"
)

// LinkLoginField is the sign-in field that carries the link credential.
const LinkLoginField = "commsync_link_login"

// LinkErrorExtraField names the gateway code in the extra data of
// ErrLinkUnavailable.
const LinkErrorExtraField = "com.commsync.link_error"

// The send-status texts of a link error. CommSync reads them (with the
// reason LinkSendStatusDeviceOffline), so keep the words "CommSync Link
// unavailable" and "CommSync Link interrupted".
const (
	// LinkSendStatusDeviceOffline is the send-status reason of a send that
	// did not leave because no computer serves the sign-in.
	LinkSendStatusDeviceOffline event.MessageStatusReason = "device_offline"
	// linkSendStatusUnavailable: the send did not leave.
	linkSendStatusUnavailable = "CommSync Link unavailable: the message did not leave"
	// linkSendStatusInterrupted: the send can have reached LinkedIn.
	linkSendStatusInterrupted = "CommSync Link interrupted: the message may have reached LinkedIn"
)

// ErrLinkUnavailable is the answer when the link gateway could not carry a
// request. It is never a sign-out: LinkedIn did not answer.
var ErrLinkUnavailable = bridgev2.RespError{
	ErrCode:    "COM.COMMSYNC.LINK_UNAVAILABLE",
	Err:        "CommSync Link unavailable: the computer that connects this account to LinkedIn is not available. Try again when it is online.",
	StatusCode: http.StatusBadRequest,
}

// linkUnavailable gives ErrLinkUnavailable with the gateway code of linkErr.
func linkUnavailable(linkErr *linkedingo.LinkError) bridgev2.RespError {
	mapped := ErrLinkUnavailable
	mapped.ExtraData = map[string]any{LinkErrorExtraField: linkErr.Code}
	return mapped
}

// linkTransport returns the transport for one sign-in. A sign-in with no
// credential, or a bridge with no gateway, gets a transport that refuses
// every request.
func (lc *LinkedInConnector) linkTransport(linkLogin string) http.RoundTripper {
	gatewayURL := ""
	if lc != nil {
		gatewayURL = lc.Config.LinkGatewayURL
	}
	return linkedingo.NewLinkTransport(gatewayURL, linkLogin)
}
