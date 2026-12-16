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
	"context"

	"github.com/google/uuid"
	"github.com/rs/zerolog"
	"maunium.net/go/mautrix/bridgev2"
	"maunium.net/go/mautrix/bridgev2/matrix"
	"maunium.net/go/mautrix/bridgev2/networkid"
	"maunium.net/go/mautrix/event"
	"maunium.net/go/mautrix/id"
)

type LinkedInConnector struct {
	Bridge *bridgev2.Bridge
	Config Config

	DirectMedia bool
}

var _ bridgev2.NetworkConnector = (*LinkedInConnector)(nil)
var _ bridgev2.TransactionIDGeneratingNetwork = (*LinkedInConnector)(nil)

func (l *LinkedInConnector) Init(bridge *bridgev2.Bridge) {
	initCapsOnce.Do(initCaps)
	l.Bridge = bridge
	// CommSync reads the send status of every message (sendstatus.go). The
	// matrix connector reads its config at send time, and Init runs before
	// any connector starts, so no send goes out with the setting off.
	if mx, ok := bridge.Matrix.(*matrix.Connector); ok && forceMessageStatusEvents(mx.Config) {
		bridge.Log.Warn().Msg("matrix.message_status_events was false; the bridge sets it to true, because CommSync reads the status of every send")
	}
	// The send check reads the message table after a session loss, so that
	// logout must keep the portals and their messages (sendstatus.go).
	if forceKeepOnBadCredentials(bridge.Config) {
		bridge.Log.Warn().Msg("bridge.cleanup_on_logout.bad_credentials had an action; the bridge sets it to nothing, because CommSync reads the message table after a session loss")
	}
}

func (l *LinkedInConnector) Start(ctx context.Context) error {
	if mx, ok := l.Bridge.Matrix.(*matrix.Connector); ok && mx.Provisioning != nil && mx.Provisioning.Router != nil {
		mx.Provisioning.Router.HandleFunc("POST /v3/commsync/direct/{identifier}", mx.Provisioning.PostCreateDM)
		mx.Provisioning.Router.HandleFunc(CommSyncMessagePath, handleCommSyncMessage(mx.Provisioning, bridgeMessageStore{db: l.Bridge.DB}))
	}
	if l.Config.LinkGatewayURL == "" {
		zerolog.Ctx(ctx).Warn().Msg("network.link_gateway_url is not set, so every LinkedIn request fails")
	}
	return l.fixLegacyMigratedTimestamps(ctx)
}

func (l *LinkedInConnector) LoadUserLogin(ctx context.Context, login *bridgev2.UserLogin) error {
	login.Client = NewLinkedInClient(ctx, l, login)
	return nil
}

func (lc *LinkedInConnector) GetName() bridgev2.BridgeName {
	return bridgev2.BridgeName{
		DisplayName:      "LinkedIn",
		NetworkURL:       "https://linkedin.com",
		NetworkIcon:      "mxc://maunium.net/CqzBEHjrLsfdqixWZgNHMlRT",
		NetworkID:        "linkedin",
		BeeperBridgeType: "linkedin",
		DefaultPort:      29341,
	}
}

func (lc *LinkedInConnector) GenerateTransactionID(userID id.UserID, roomID id.RoomID, eventType event.Type) networkid.RawTransactionID {
	return networkid.RawTransactionID(uuid.NewString())
}
