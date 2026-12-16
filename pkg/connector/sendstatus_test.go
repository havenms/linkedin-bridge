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
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"maunium.net/go/mautrix/bridgev2/bridgeconfig"
	"maunium.net/go/mautrix/bridgev2/database"
	"maunium.net/go/mautrix/bridgev2/networkid"
	"maunium.net/go/mautrix/id"
)

func TestForceMessageStatusEvents(t *testing.T) {
	off := &bridgeconfig.Config{}
	assert.True(t, forceMessageStatusEvents(off))
	assert.True(t, off.Matrix.MessageStatusEvents)

	on := &bridgeconfig.Config{}
	on.Matrix.MessageStatusEvents = true
	assert.False(t, forceMessageStatusEvents(on))
	assert.True(t, on.Matrix.MessageStatusEvents)

	assert.False(t, forceMessageStatusEvents(nil))
}

func TestForceKeepOnBadCredentials(t *testing.T) {
	on := &bridgeconfig.BridgeConfig{}
	on.CleanupOnLogout.Enabled = true
	on.CleanupOnLogout.Manual.Private = bridgeconfig.CleanupActionDelete
	on.CleanupOnLogout.BadCredentials.Private = bridgeconfig.CleanupActionDelete
	on.CleanupOnLogout.BadCredentials.SharedHasUsers = bridgeconfig.CleanupActionKick
	assert.True(t, forceKeepOnBadCredentials(on))
	assert.True(t, on.CleanupOnLogout.Enabled)
	assert.Equal(t, bridgeconfig.CleanupActionDelete, on.CleanupOnLogout.Manual.Private)
	assert.Equal(t, bridgeconfig.CleanupActionNothing, on.CleanupOnLogout.BadCredentials.Private)
	assert.Equal(t, bridgeconfig.CleanupActionNothing, on.CleanupOnLogout.BadCredentials.SharedHasUsers)

	kept := &bridgeconfig.BridgeConfig{}
	kept.CleanupOnLogout.BadCredentials.Private = bridgeconfig.CleanupActionNothing
	assert.False(t, forceKeepOnBadCredentials(kept))

	assert.False(t, forceKeepOnBadCredentials(nil))
}

type fakeMessageStore struct {
	messages map[id.EventID]*database.Message
	logins   map[networkid.UserLoginID]*database.UserLogin
	err      error
}

func (s *fakeMessageStore) GetPartByMXID(_ context.Context, mxid id.EventID) (*database.Message, error) {
	if s.err != nil {
		return nil, s.err
	}
	return s.messages[mxid], nil
}

func (s *fakeMessageStore) GetLoginByID(_ context.Context, loginID networkid.UserLoginID) (*database.UserLogin, error) {
	if s.err != nil {
		return nil, s.err
	}
	return s.logins[loginID], nil
}

func TestCommSyncMessageDelivered(t *testing.T) {
	ctx := context.Background()
	const owner = id.UserID("@cs-owner:example.com")
	const other = id.UserID("@cs-other:example.com")
	sentAt := time.UnixMilli(1_765_000_000_000)
	store := &fakeMessageStore{
		messages: map[id.EventID]*database.Message{
			"$sent": {
				ID: "urn:li:msg_message:1", MXID: "$sent", SenderMXID: owner, Timestamp: sentAt,
				Room: networkid.PortalKey{ID: "urn:li:msg_conversation:1", Receiver: "login-owner"},
			},
			"$group": {
				ID: "urn:li:msg_message:2", MXID: "$group", SenderMXID: owner, Timestamp: sentAt,
				Room: networkid.PortalKey{ID: "urn:li:msg_conversation:2"},
			},
			"$no-remote-id": {
				MXID: "$no-remote-id", SenderMXID: owner,
				Room: networkid.PortalKey{ID: "urn:li:msg_conversation:1", Receiver: "login-owner"},
			},
			"$foreign-portal": {
				ID: "urn:li:msg_message:3", MXID: "$foreign-portal", SenderMXID: owner,
				Room: networkid.PortalKey{ID: "urn:li:msg_conversation:3", Receiver: "login-other"},
			},
			"$deleted-login": {
				ID: "urn:li:msg_message:4", MXID: "$deleted-login", SenderMXID: owner, Timestamp: sentAt,
				Room: networkid.PortalKey{ID: "urn:li:msg_conversation:4", Receiver: "login-gone"},
			},
		},
		logins: map[networkid.UserLoginID]*database.UserLogin{
			"login-owner": {ID: "login-owner", UserMXID: owner},
			"login-other": {ID: "login-other", UserMXID: other},
		},
	}

	cases := []struct {
		name  string
		user  id.UserID
		event id.EventID
		want  RespCommSyncMessage
	}{
		{"a send that LinkedIn took", owner, "$sent", RespCommSyncMessage{Delivered: true, At: sentAt.UnixMilli()}},
		{"a group portal with no receiver", owner, "$group", RespCommSyncMessage{Delivered: true, At: sentAt.UnixMilli()}},
		{"a deleted receiver login keeps the sender check", owner, "$deleted-login", RespCommSyncMessage{Delivered: true, At: sentAt.UnixMilli()}},
		{"no row", owner, "$unknown", RespCommSyncMessage{}},
		{"a row with no remote id", owner, "$no-remote-id", RespCommSyncMessage{}},
		{"another user asks", other, "$sent", RespCommSyncMessage{}},
		{"the receiver login is another user's", owner, "$foreign-portal", RespCommSyncMessage{}},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			got, err := commSyncMessageDelivered(ctx, store, c.user, c.event)
			require.NoError(t, err)
			assert.Equal(t, c.want, got)
		})
	}

	t.Run("a database error is an error, never an answer", func(t *testing.T) {
		_, err := commSyncMessageDelivered(ctx, &fakeMessageStore{err: errors.New("db down")}, owner, "$sent")
		assert.Error(t, err)
	})
}

func TestCommSyncMessageRouteNeedsAnEventID(t *testing.T) {
	handler := handleCommSyncMessage(nil, &fakeMessageStore{})
	for _, query := range []string{"", "?event_id=", "?event_id=not-an-event"} {
		rec := httptest.NewRecorder()
		handler(rec, httptest.NewRequest(http.MethodGet, "/v3/commsync/message"+query, nil))
		assert.Equal(t, http.StatusBadRequest, rec.Code, query)
		assert.Contains(t, rec.Body.String(), "M_INVALID_PARAM", query)
	}
}
