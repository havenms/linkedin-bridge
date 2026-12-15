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
	"sync"
	"sync/atomic"
	"time"

	"github.com/google/uuid"
	"github.com/rs/zerolog"
	"go.mau.fi/util/jsontime"
	"maunium.net/go/mautrix/bridgev2"
	"maunium.net/go/mautrix/bridgev2/networkid"
	"maunium.net/go/mautrix/bridgev2/status"
	"maunium.net/go/mautrix/id"

	"go.mau.fi/mautrix-linkedin/pkg/connector/linkedinfmt"
	"go.mau.fi/mautrix-linkedin/pkg/connector/matrixfmt"
	"go.mau.fi/mautrix-linkedin/pkg/linkedingo"
)

type ConversationReadState struct {
	LastReadAt jsontime.UnixMilli
	Read       bool
}

type LinkedInClient struct {
	main      *LinkedInConnector
	userID    networkid.UserID
	userLogin *bridgev2.UserLogin
	client    *linkedingo.Client

	sessID                uuid.UUID
	syncConversationsLock sync.Mutex
	conversationStateLock sync.Mutex
	conversationLastRead  map[linkedingo.URN]jsontime.UnixMilli
	conversationReadState map[linkedingo.URN]ConversationReadState

	linkedinFmtParams linkedinfmt.FormatParams
	matrixParser      *matrixfmt.HTMLParser

	remoteProfileLock sync.Mutex
	blockSyncLock     sync.Mutex
	blockSyncTime     time.Time
	blockedUsers      atomic.Pointer[map[networkid.UserID]bool]

	ackedMessagesLock sync.Mutex
	ackedMessages     map[linkedingo.URN]time.Time

	// CommSync: the safety net for incoming messages (catchup.go).
	catchUps               catchUpLoop
	catchUpLock            sync.Mutex
	catchUpRunLock         sync.Mutex
	catchUpFailures        map[string]int
	catchUpTruncatedLogged bool
	catchUpRefusedLists    map[string]bool
	// deltaOutsideInbox holds, under catchUpLock, the changed conversations
	// outside the inbox that wait for a full catch-up pass.
	deltaOutsideInbox []linkedingo.Conversation
	onlineWatch       onlineWatch
	link              *linkedingo.LinkTransport
	incoming          incomingHealth
}

var (
	_ bridgev2.NetworkAPI = (*LinkedInClient)(nil)
	// _ bridgev2.ContactListingNetworkAPI        = (*LinkedInClient)(nil)
	// _ bridgev2.UserSearchingNetworkAPI         = (*LinkedInClient)(nil)
)

func NewLinkedInClient(ctx context.Context, lc *LinkedInConnector, login *bridgev2.UserLogin) *LinkedInClient {
	userID := networkid.UserID(login.ID)
	client := &LinkedInClient{
		main:                  lc,
		userID:                userID,
		userLogin:             login,
		conversationLastRead:  map[linkedingo.URN]jsontime.UnixMilli{},
		conversationReadState: map[linkedingo.URN]ConversationReadState{},
	}
	meta := login.Metadata.(*UserLoginMetadata)
	// CommSync: the catch-up box exists before any goroutine of the login
	// can save the metadata (see catchUpBox).
	if meta.CatchUp == nil {
		meta.CatchUp = &catchUpBox{}
	}
	cookies := meta.Cookies
	if cookies == nil {
		zerolog.Ctx(ctx).Warn().Msg("No cookies found in login metadata, using empty cookie jar")
		cookies = linkedingo.NewEmptyStringCookieJar()
	}
	transport := lc.linkTransport(meta.LinkLogin)
	// CommSync: the online edges of the computer come from the same
	// transport (catchup.go).
	client.link, _ = transport.(*linkedingo.LinkTransport)
	client.client = linkedingo.NewClient(
		ctx,
		linkedingo.NewURN(login.ID),
		cookies,
		transport,
		meta.XLIPageInstance,
		meta.XLITrack,
		meta.ConversationsSyncToken,
		linkedingo.Handlers{
			Heartbeat: func(ctx context.Context) {
				if login.BridgeState.GetPrevUnsent().StateEvent != status.StateConnected {
					login.BridgeState.Send(client.connectedState())
				}
			},
			ClientConnection: func(ctx context.Context, conn *linkedingo.ClientConnection) {
				client.incoming.streamUp(time.Now())
				login.BridgeState.Send(client.connectedState())

				if client.sessID != conn.SessID {
					zerolog.Ctx(ctx).Debug().
						Stringer("old_sess_id", client.sessID).
						Stringer("new_sess_id", conn.SessID).
						Msg("Session ID changed, resyncing conversations")
					go client.syncConversations(ctx)
					go client.syncBlockedUsers(ctx)
					client.sessID = conn.SessID
				}
				// CommSync: the catch-up runs in its own loop, so the stream
				// reader never waits on it.
				client.catchUps.kickNow(catchUpReasonReconnect)
			},
			TransientDisconnect: func(ctx context.Context, err error) {
				client.incoming.streamDown()
				client.onTransientDisconnect(ctx, err)
			},
			BadCredentials: client.onBadCredentials,
			DecoratedEvent: client.onDecoratedEvent,
			ConversationsSyncToken: func(ctx context.Context, syncToken string) {
				meta.ConversationsSyncToken = syncToken
				err := login.Save(ctx)
				if err != nil {
					zerolog.Ctx(ctx).Error().Err(err).Msg("Failed to save sync token")
				}
			},
		},
	)

	client.linkedinFmtParams = linkedinfmt.FormatParams{
		GetMXIDByURN: func(ctx context.Context, entityURN linkedingo.URN) (id.UserID, error) {
			ghost, err := lc.Bridge.GetGhostByID(ctx, networkid.UserID(entityURN.ID()))
			if err != nil {
				return "", err
			}
			// FIXME this should look for user logins by ID, not hardcode the current user
			if networkid.UserID(entityURN.ID()) == client.userID {
				return client.userLogin.UserMXID, nil
			}
			return ghost.Intent.GetMXID(), nil
		},
	}
	client.matrixParser = &matrixfmt.HTMLParser{
		GetGhostDetails: func(ctx context.Context, ui id.UserID) (networkid.UserID, string, bool) {
			if ui == client.userLogin.UserMXID {
				return client.userID, client.userLogin.RemoteName, true
			}
			if userID, ok := lc.Bridge.Matrix.ParseGhostMXID(ui); !ok {
				return "", "", false
			} else if ghost, err := lc.Bridge.DB.Ghost.GetByID(ctx, userID); err != nil {
				return "", "", false
			} else {
				return userID, ghost.Name, true
			}
		},
	}
	return client
}

func (l *LinkedInClient) Connect(ctx context.Context) {
	if !l.IsLoggedIn() {
		zerolog.Ctx(ctx).Warn().Msg("user is not logged in, sending bad credentials state")
		l.userLogin.BridgeState.Send(status.BridgeState{
			StateEvent: status.StateBadCredentials,
			Error:      "linkedin-no-auth",
			Message:    "User does not have the necessary cookies",
		})
		return
	}

	l.userLogin.BridgeState.Send(status.BridgeState{StateEvent: status.StateConnecting})

	l.getConversationsBySyncToken(ctx)
	if !l.IsLoggedIn() {
		return
	}
	if err := l.client.RealtimeConnect(ctx); err != nil {
		l.userLogin.BridgeState.Send(status.BridgeState{
			StateEvent: status.StateBadCredentials,
			Error:      "linkedin-logged-out",
			Message:    "Failed to connect to the realtime stream",
			Info:       map[string]any{"go_error": err.Error()},
		})
		return
	}
	// CommSync: the safety net for incoming messages (catchup.go).
	l.catchUps.start(ctx, catchUpEvery, catchUpRetry, l.catchUp)
	l.watchOnline(ctx)
}

func (l *LinkedInClient) Disconnect() {
	// CommSync: stop the safety net first, so it starts no request.
	l.stopIncomingSafetyNet()
	l.client.RealtimeDisconnect()
}

func (l *LinkedInClient) IsLoggedIn() bool {
	return l.client.IsLoggedIn()
}

func (l *LinkedInClient) IsThisUser(ctx context.Context, userID networkid.UserID) bool {
	return l.userID == userID
}

func (l *LinkedInClient) LogoutRemote(ctx context.Context) {
	l.Disconnect()
	if !l.IsLoggedIn() {
		return
	}
	if err := l.client.Logout(ctx); err != nil {
		zerolog.Ctx(ctx).Error().Err(err).Msg("error logging out of remote")
	}
}
