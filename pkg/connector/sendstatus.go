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

// CommSync: the result of each send.
//
// CommSync moves a message to Delivered or Not delivered when it reads the
// com.beeper.message_send_status event of the send. Two things can stop that
// event:
//
//   - bridgev2 sends it only when matrix.message_status_events is true, and the
//     upstream default is false. forceMessageStatusEvents sets it to true when
//     the bridge starts.
//   - bridgev2 keeps the event in memory until it goes out. A crash or a
//     restart right after a send can lose it.
//
// For the second case, the route GET /_matrix/provision/v3/commsync/message
// tells CommSync if LinkedIn took a send. It reads the bridge message table
// only. A row with a remote message id for the Matrix event id means that
// LinkedIn took the message. The route never sends anything to LinkedIn.

import (
	"context"
	"net/http"

	"github.com/rs/zerolog"
	"maunium.net/go/mautrix"
	"maunium.net/go/mautrix/bridgev2/bridgeconfig"
	"maunium.net/go/mautrix/bridgev2/database"
	"maunium.net/go/mautrix/bridgev2/matrix"
	"maunium.net/go/mautrix/bridgev2/networkid"
	"maunium.net/go/mautrix/id"

	"go.mau.fi/util/exhttp"
)

// CommSyncMessagePath is the provisioning route of the send check.
const CommSyncMessagePath = "GET /v3/commsync/message"

// forceMessageStatusEvents sets matrix.message_status_events to true. It
// returns true when the config had it off. A nil config changes nothing.
func forceMessageStatusEvents(cfg *bridgeconfig.Config) bool {
	if cfg == nil || cfg.Matrix.MessageStatusEvents {
		return false
	}
	cfg.Matrix.MessageStatusEvents = true
	return true
}

// forceKeepOnBadCredentials sets every bridge.cleanup_on_logout.bad_credentials
// action to nothing. It returns true when the config had another action. A
// nil config changes nothing.
//
// CommSync asks the send check about the open sends of a login right after a
// session loss (bad credentials). A cleanup there would delete the portals and
// their message rows, so the check would always answer false, and a send that
// LinkedIn took would show Not delivered. A manual logout is different: it is
// the removal of the line in CommSync, so its cleanup (bridgev2.yq) deletes
// the login's own portals, and CommSync then purges the rooms from the
// homeserver (apps/server/src/providers/bridge/purge.ts).
func forceKeepOnBadCredentials(cfg *bridgeconfig.BridgeConfig) bool {
	if cfg == nil {
		return false
	}
	bc := &cfg.CleanupOnLogout.BadCredentials
	changed := false
	for _, action := range []*bridgeconfig.CleanupAction{&bc.Private, &bc.Relayed, &bc.SharedNoUsers, &bc.SharedHasUsers} {
		if *action != bridgeconfig.CleanupActionNothing && *action != bridgeconfig.CleanupActionNull {
			*action = bridgeconfig.CleanupActionNothing
			changed = true
		}
	}
	return changed
}

// commSyncMessageStore is the part of the bridge database that the send
// check reads.
type commSyncMessageStore interface {
	GetPartByMXID(ctx context.Context, mxid id.EventID) (*database.Message, error)
	GetLoginByID(ctx context.Context, loginID networkid.UserLoginID) (*database.UserLogin, error)
}

type bridgeMessageStore struct {
	db *database.Database
}

func (s bridgeMessageStore) GetPartByMXID(ctx context.Context, mxid id.EventID) (*database.Message, error) {
	return s.db.Message.GetPartByMXID(ctx, mxid)
}

func (s bridgeMessageStore) GetLoginByID(ctx context.Context, loginID networkid.UserLoginID) (*database.UserLogin, error) {
	return s.db.UserLogin.GetByID(ctx, loginID)
}

// RespCommSyncMessage is the answer of the send check. At is the time that
// LinkedIn gave the message, in milliseconds since the epoch.
type RespCommSyncMessage struct {
	Delivered bool  `json:"delivered"`
	At        int64 `json:"at,omitempty"`
}

// commSyncMessageDelivered answers the send check for one Matrix event.
//
// The answer is delivered only when all of these are true:
//   - the message table has a row for the event, with a remote message id;
//   - the asking user sent the event;
//   - when the row names a receiver login that still exists, the asking user
//     holds that login.
//
// Any other row, or no row, is not delivered.
func commSyncMessageDelivered(ctx context.Context, store commSyncMessageStore, user id.UserID, eventID id.EventID) (RespCommSyncMessage, error) {
	msg, err := store.GetPartByMXID(ctx, eventID)
	if err != nil {
		return RespCommSyncMessage{}, err
	}
	if msg == nil || msg.ID == "" || msg.SenderMXID != user {
		return RespCommSyncMessage{}, nil
	}
	if msg.Room.Receiver != "" {
		login, err := store.GetLoginByID(ctx, msg.Room.Receiver)
		if err != nil {
			return RespCommSyncMessage{}, err
		}
		if login != nil && login.UserMXID != user {
			return RespCommSyncMessage{}, nil
		}
	}
	resp := RespCommSyncMessage{Delivered: true}
	if !msg.Timestamp.IsZero() {
		resp.At = msg.Timestamp.UnixMilli()
	}
	return resp, nil
}

// handleCommSyncMessage serves the send check. The provisioning auth runs
// first, so the user is the owner of the token.
func handleCommSyncMessage(prov *matrix.ProvisioningAPI, store commSyncMessageStore) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		eventID := id.EventID(r.URL.Query().Get("event_id"))
		if eventID == "" || eventID[0] != '$' {
			mautrix.MInvalidParam.WithMessage("event_id must be a Matrix event ID").Write(w)
			return
		}
		resp, err := commSyncMessageDelivered(r.Context(), store, prov.GetUser(r).MXID, eventID)
		if err != nil {
			zerolog.Ctx(r.Context()).Err(err).Msg("Failed to read the message table for a send check")
			mautrix.MUnknown.WithMessage("Failed to read the message").Write(w)
			return
		}
		exhttp.WriteJSONResponse(w, http.StatusOK, resp)
	}
}
