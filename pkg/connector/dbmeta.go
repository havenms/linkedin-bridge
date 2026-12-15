// mautrix-linkedin - A Matrix-LinkedIn puppeting bridge.
// Copyright (C) 2025 Sumner Evans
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
	"net/http"

	"go.mau.fi/util/jsontime"
	"maunium.net/go/mautrix/bridgev2/database"

	"go.mau.fi/mautrix-linkedin/pkg/linkedingo"
)

func (lc *LinkedInConnector) GetDBMetaTypes() database.MetaTypes {
	return database.MetaTypes{
		Reaction: nil,
		Portal: func() any {
			return &PortalMetadata{}
		},
		Message: func() any {
			return &MessageMetadata{}
		},
		Ghost: nil,
		UserLogin: func() any {
			return &UserLoginMetadata{}
		},
	}
}

type UserLoginMetadata struct {
	Cookies                 *linkedingo.StringCookieJar `json:"cookies,omitempty"`
	XLITrack                string                      `json:"x_li_track,omitempty"`
	XLIPageInstance         string                      `json:"x_li_page_instance,omitempty"`
	BrowserHeaders          http.Header                 `json:"browser_headers,omitempty"`
	ConversationsSyncToken  string                      `json:"conversations_sync_token,omitempty"`
	ConversationsSyncedUpTo jsontime.UnixMilli          `json:"conversations_paged_up_to,omitempty"`

	PartialSyncStart  jsontime.UnixMilli `json:"partial_sync_start,omitempty"`
	PartialSyncOldest jsontime.UnixMilli `json:"partial_sync_oldest,omitempty"`

	// CommSync: the link credential of this sign-in (see link.go).
	LinkLogin string `json:"link_login,omitempty"`
	// CommSync: the catch-up watermark and the pass in progress
	// (catchup_pass.go). A new sign-in keeps it, so the catch-up after the
	// sign-in reads back to the last full catch-up.
	CatchUp *catchUpState `json:"commsync_catch_up,omitempty"`
}

func (m *UserLoginMetadata) CopyFrom(other any) {
	updated := other.(*UserLoginMetadata)
	m.Cookies = updated.Cookies
	m.XLITrack = updated.XLITrack
	m.XLIPageInstance = updated.XLIPageInstance
	m.BrowserHeaders = updated.BrowserHeaders
	// CommSync: a new sign-in replaces the link credential.
	m.LinkLogin = updated.LinkLogin
}

type PortalMetadata struct {
	DisabledFeatures []linkedingo.ConversationFeature `json:"disabled_features,omitempty"`
	Pending          bool                             `json:"pending,omitzero"`
	SentMessage      bool                             `json:"sent_message,omitzero"`
}

type MessageMetadata struct {
	DirectMediaMeta *DirectMediaMeta `json:"direct_media_meta,omitempty"`
	EditHash        []byte           `json:"edit_hash,omitempty"`
}

type DirectMediaMeta struct {
	MimeType  string             `json:"mime_type"`
	URL       string             `json:"url"`
	ExpiresAt jsontime.UnixMilli `json:"expires_at,omitempty"`
}
