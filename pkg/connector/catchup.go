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

// The safety net for incoming messages.
//
// Incoming messages have two paths: the realtime stream, and the catch-up
// (getConversationsBySyncToken). Upstream runs the catch-up on Connect and
// on each ClientConnection event of the stream. Two gaps lost messages:
//
//  1. Nothing asks LinkedIn again between two reconnects. A stream that is
//     open but carries no events loses every message until it ends.
//  2. A catch-up backfills a conversation only when the newest message that
//     LinkedIn lists is not in the database (CheckNeedsBackfillFunc). When
//     the stream missed a reply, and a later message of the user's own got
//     into the database first (a send from CommSync, or an echo that the
//     stream did deliver), the reply is behind a known newest message. No
//     later sync fetches it.
//
// The safety net closes both gaps:
//
//   - One loop for each client runs the catch-up every catchUpEvery, and at
//     once on a kick. Each reconnect of the stream kicks it. After a catch-up
//     that failed, the next one runs after catchUpRetry, and the wait doubles
//     with each failure in a row up to catchUpEvery. So the bridge sees a
//     computer that comes back online within catchUpEvery at most, and an
//     offline computer costs few requests and few log lines.
//   - Each catch-up reads the newest page (gapPageSize messages) of every
//     conversation in its delta, and queues each message that the database
//     does not hold. The first catch-up after Connect also reads the
//     conversations of this login with a message in the last
//     gapRepairWindow (at most gapRepairMaxPortals), so a gap from before a
//     restart closes too.
//   - A repaired message older than liveRepairMaxAge carries
//     historyContentKey, so CommSync files it as history: no badge, no push,
//     no AI run.
//   - A repaired message that the stream had to deliver counts as missed by
//     the stream: the stream was up when LinkedIn delivered the message,
//     streamGrace has passed, and the stream did not acknowledge it. The
//     count goes into the bridge state (incomingStateKey), which CommSync
//     reads on each session check, and a warning goes to the log.
//
// The loop follows the CommSync rule for retry loops: one scheduler, a stop
// flag that every teardown sets first, and no second timer.

import (
	"context"
	"errors"
	"slices"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/rs/zerolog"
	"maunium.net/go/mautrix/bridgev2"
	"maunium.net/go/mautrix/bridgev2/networkid"
	"maunium.net/go/mautrix/bridgev2/simplevent"
	"maunium.net/go/mautrix/bridgev2/status"

	"go.mau.fi/mautrix-linkedin/pkg/linkedingo"
)

const (
	// catchUpEvery is the time between two catch-ups while they succeed.
	catchUpEvery = 5 * time.Minute
	// catchUpRetry is the first wait after a catch-up that failed.
	catchUpRetry = 30 * time.Second
	// gapPageSize is how many of the newest messages of a conversation a
	// repair reads.
	gapPageSize = 20
	// gapRepairWindow and gapRepairMaxPortals bound the repair on Connect.
	gapRepairWindow     = 30 * 24 * time.Hour
	gapRepairMaxPortals = 25
	// gapRepairPace is the wait between two page reads of one catch-up.
	gapRepairPace = time.Second
	// liveRepairMaxAge is the age above which a repaired message is history.
	liveRepairMaxAge = 6 * time.Hour
	// streamGrace is the time the stream has to deliver a message before a
	// catch-up that finds the message counts it as missed by the stream.
	streamGrace = 2 * time.Minute

	// historyContentKey marks a message that CommSync files as history.
	historyContentKey = "com.commsync.history"
	// incomingStateKey is the key of the incoming health in the bridge
	// state info.
	incomingStateKey = "com.commsync.incoming"

	catchUpReasonConnect   = "connect"
	catchUpReasonTimer     = "timer"
	catchUpReasonReconnect = "reconnect"
)

// catchUpLoop runs one function again and again: at once after start, then
// after every, after retry when the last run failed, and at once on a kick.
// Only one run is in flight at a time. Kicks while a run is in flight fold
// into one. Every run has the reason catchUpReasonConnect until a run with
// that reason succeeds, so the wide sweep of the first run is never lost to
// a failure (for example, the computer is asleep when the bridge starts).
type catchUpLoop struct {
	mu      sync.Mutex
	stopped bool
	cancel  context.CancelFunc
	done    chan struct{}
	kick    chan string
}

// start starts the loop. A loop that runs already stays as it is, so a
// second start never makes a second scheduler.
func (c *catchUpLoop) start(ctx context.Context, every, retry time.Duration, run func(context.Context, string) error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.cancel != nil {
		return
	}
	c.stopped = false
	ctx, cancel := context.WithCancel(ctx)
	kick := make(chan string, 1)
	done := make(chan struct{})
	c.cancel, c.kick, c.done = cancel, kick, done
	go func() {
		defer close(done)
		reason := catchUpReasonConnect
		connectDone := false
		failures := 0
		for {
			if !connectDone {
				reason = catchUpReasonConnect
			}
			wait := every
			err := run(ctx, reason)
			if ctx.Err() != nil {
				return
			}
			if err != nil {
				wait = retryWait(retry, every, failures)
				failures++
			} else {
				failures = 0
				connectDone = connectDone || reason == catchUpReasonConnect
			}
			timer := time.NewTimer(wait)
			select {
			case <-ctx.Done():
				timer.Stop()
				return
			case reason = <-kick:
				timer.Stop()
			case <-timer.C:
				reason = catchUpReasonTimer
			}
		}
	}()
}

// retryWait is the wait after a failed run: retry, twice as long after
// each failure in a row, and never longer than every.
func retryWait(retry, every time.Duration, failures int) time.Duration {
	wait := retry
	for i := 0; i < failures && wait < every; i++ {
		wait *= 2
	}
	return min(wait, every)
}

// kickNow asks for a run as soon as the run in flight ends.
func (c *catchUpLoop) kickNow(reason string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.stopped || c.kick == nil {
		return
	}
	select {
	case c.kick <- reason:
	default:
	}
}

// stop sets the stop flag first, then ends the loop and waits for it.
func (c *catchUpLoop) stop() {
	c.mu.Lock()
	c.stopped = true
	cancel, done := c.cancel, c.done
	c.cancel, c.kick, c.done = nil, nil, nil
	c.mu.Unlock()
	if cancel != nil {
		cancel()
		<-done
	}
}

// stopIncomingSafetyNet ends the catch-up loop, and then marks the stream
// down. A stream-up time that outlived a disconnect would count a message
// from the gap between two connections as missed by the stream.
func (l *LinkedInClient) stopIncomingSafetyNet() {
	l.catchUps.stop()
	l.incoming.streamDown()
}

// incomingHealth is what the safety net knows about the stream.
type incomingHealth struct {
	mu             sync.Mutex
	streamUpSince  time.Time
	missedByStream int
	lastMissedAt   time.Time
}

func (h *incomingHealth) streamUp(now time.Time) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.streamUpSince.IsZero() {
		h.streamUpSince = now
	}
}

func (h *incomingHealth) streamDown() {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.streamUpSince = time.Time{}
}

// missedByStreamAt is true for a message that the stream had to deliver:
// the stream was up when LinkedIn delivered it, and streamGrace has passed.
func (h *incomingHealth) missedByStreamAt(deliveredAt, now time.Time) bool {
	h.mu.Lock()
	defer h.mu.Unlock()
	return !h.streamUpSince.IsZero() &&
		!deliveredAt.Before(h.streamUpSince) &&
		now.Sub(deliveredAt) >= streamGrace
}

func (h *incomingHealth) addMissed(n int, now time.Time) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.missedByStream += n
	h.lastMissedAt = now
}

// info is the bridge state info, or nil when the stream missed nothing.
func (h *incomingHealth) info() map[string]any {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.missedByStream == 0 {
		return nil
	}
	return map[string]any{incomingStateKey: map[string]any{
		"missed_by_stream": h.missedByStream,
		"last_missed_at":   h.lastMissedAt.UnixMilli(),
	}}
}

// connectedState is the CONNECTED state, with the incoming health.
func (l *LinkedInClient) connectedState() status.BridgeState {
	return status.BridgeState{StateEvent: status.StateConnected, Info: l.incoming.info()}
}

// gapMessages returns the messages of a page that the database does not
// hold, oldest first. It skips recalled and system messages, every message
// from before the oldest message that the portal holds (the backfill owns
// that range), and every message after newestAllowed. A message that young
// can be a send of our own whose row the bridge still writes, or an event
// that the portal still works on, so the stream and the next catch-up own it.
func gapMessages(page []linkedingo.Message, oldestKnown, newestAllowed time.Time, known func(linkedingo.Message) bool) []linkedingo.Message {
	var out []linkedingo.Message
	for _, msg := range page {
		switch msg.MessageBodyRenderFormat {
		case linkedingo.MessageBodyRenderFormatRecalled, linkedingo.MessageBodyRenderFormatSystem:
			continue
		}
		if msg.EntityURN.IsEmpty() || msg.DeliveredAt.IsZero() {
			continue
		}
		if !msg.DeliveredAt.After(oldestKnown) || msg.DeliveredAt.After(newestAllowed) || known(msg) {
			continue
		}
		out = append(out, msg)
	}
	sort.SliceStable(out, func(i, j int) bool { return out[i].DeliveredAt.Before(out[j].DeliveredAt.Time) })
	return out
}

// isHistoryRepair is true for a repaired message that CommSync files as
// history.
func isHistoryRepair(deliveredAt, now time.Time) bool {
	return now.Sub(deliveredAt) > liveRepairMaxAge
}

// markHistory adds the history marker to every part of a message.
func markHistory(cm *bridgev2.ConvertedMessage) {
	if cm == nil {
		return
	}
	for _, part := range cm.Parts {
		if part.Extra == nil {
			part.Extra = map[string]any{}
		}
		part.Extra[historyContentKey] = true
	}
}

// isPendingPortal is true for a room that has no LinkedIn conversation yet.
func isPendingPortal(id networkid.PortalID) bool {
	return strings.HasPrefix(string(id), pendingPrefix) || strings.HasPrefix(string(id), pendingDMPortalIDPrefix)
}

// isNotSentLinkError is true for a link error that proves nothing left: the
// computer is offline or the gateway is away. The run stops and tries again
// after catchUpRetry.
func isNotSentLinkError(err error) bool {
	linkErr, ok := linkedingo.AsLinkError(err)
	return ok && !linkErr.MaybeSent()
}

// errCatchUpNotLoggedIn ends a run before any request. It is an error, so
// the loop tries again and keeps the reason of the run.
var errCatchUpNotLoggedIn = errors.New("the login has no session yet")

// catchUp is one run of the safety net. It returns nil only when it read
// every conversation that the reason asks for, or logged why it could not.
func (l *LinkedInClient) catchUp(ctx context.Context, reason string) error {
	if !l.IsLoggedIn() {
		return errCatchUpNotLoggedIn
	}
	log := zerolog.Ctx(ctx).With().Str("action", "commsync_catch_up").Str("reason", reason).Logger()
	ctx = log.WithContext(ctx)

	convs, err := l.getConversationsBySyncToken(ctx)
	if err != nil {
		return err
	}
	var keys []networkid.PortalKey
	seen := map[networkid.PortalKey]bool{}
	for _, conv := range convs {
		if !slices.Contains(conv.Categories, "INBOX") {
			l.warnOutsideInbox(ctx, conv)
			continue
		}
		key := l.makePortalKey(conv)
		if !seen[key] {
			seen[key] = true
			keys = append(keys, key)
		}
	}
	if reason == catchUpReasonConnect {
		recent, err := l.recentPortals(ctx, time.Now())
		if err != nil {
			log.Err(err).Msg("Failed to list the recent conversations for the gap repair")
		}
		for _, key := range recent {
			if !seen[key] {
				seen[key] = true
				keys = append(keys, key)
			}
		}
	}

	repaired, missed := 0, 0
	for i, key := range keys {
		if i > 0 {
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(gapRepairPace):
			}
		}
		r, m, err := l.repairGap(ctx, key, time.Now())
		repaired += r
		missed += m
		if err != nil {
			if isNotSentLinkError(err) || ctx.Err() != nil {
				return err
			}
			log.Err(err).Str("portal_id", string(key.ID)).Msg("Failed to check a conversation for missed messages")
		}
	}
	if missed > 0 {
		l.incoming.addMissed(missed, time.Now())
		log.Warn().
			Int("missed_by_stream", missed).
			Int("repaired", repaired).
			Msg("The realtime stream missed messages; the catch-up brought them")
		l.userLogin.BridgeState.Send(l.connectedState())
	} else if repaired > 0 {
		log.Warn().Int("repaired", repaired).Msg("The catch-up brought messages that the bridge did not have")
	}
	return nil
}

// repairGap reads the newest page of one conversation and queues each
// message that the database does not hold. It returns how many it queued,
// and how many of those the stream had to deliver.
func (l *LinkedInClient) repairGap(ctx context.Context, key networkid.PortalKey, now time.Time) (repaired, missed int, err error) {
	if isPendingPortal(key.ID) {
		return 0, 0, nil
	}
	portal, err := l.main.Bridge.GetExistingPortalByKey(ctx, key)
	if err != nil || portal == nil || portal.MXID == "" {
		return 0, 0, err
	}
	oldest, err := l.main.Bridge.DB.Message.GetFirstPortalMessage(ctx, key)
	if err != nil || oldest == nil {
		// No message yet: the first backfill owns this conversation.
		return 0, 0, err
	}
	page, err := l.client.GetMessagesBefore(ctx, linkedingo.NewURN(key.ID), now, gapPageSize)
	if err != nil {
		return 0, 0, err
	}
	var dbErr error
	gap := gapMessages(page.Elements, oldest.Timestamp, now.Add(-streamGrace), func(msg linkedingo.Message) bool {
		parts, err := l.main.Bridge.DB.Message.GetAllPartsByID(ctx, key.Receiver, msg.MessageID())
		if err != nil {
			dbErr = err
			return true
		}
		return len(parts) > 0
	})
	if dbErr != nil {
		return 0, 0, dbErr
	}
	for _, msg := range gap {
		if l.wasDeliveredByStream(msg.EntityURN) {
			// The stream brought it, and the portal still works on it.
			continue
		}
		if l.incoming.missedByStreamAt(msg.DeliveredAt.Time, now) {
			missed++
		}
		l.queueRepairedMessage(ctx, key, msg, isHistoryRepair(msg.DeliveredAt.Time, now))
		repaired++
	}
	return repaired, missed, nil
}

// wasDeliveredByStream is true for a message that the stream delivered in
// the last ackedMessageTTL.
func (l *LinkedInClient) wasDeliveredByStream(messageURN linkedingo.URN) bool {
	l.ackedMessagesLock.Lock()
	defer l.ackedMessagesLock.Unlock()
	ackedAt, ok := l.ackedMessages[messageURN]
	return ok && time.Since(ackedAt) < ackedMessageTTL
}

// queueRepairedMessage queues one message that the stream and the backfill
// both missed. It never creates a portal.
func (l *LinkedInClient) queueRepairedMessage(ctx context.Context, key networkid.PortalKey, msg linkedingo.Message, history bool) {
	convert := l.convertToMatrix
	if msg.MessageBodyRenderFormat == linkedingo.MessageBodyRenderFormatEdited {
		convert = l.convertUnbridgedEditToMatrix
	}
	if history {
		inner := convert
		convert = func(ctx context.Context, portal *bridgev2.Portal, intent bridgev2.MatrixAPI, msg linkedingo.Message) (*bridgev2.ConvertedMessage, error) {
			cm, err := inner(ctx, portal, intent, msg)
			markHistory(cm)
			return cm, err
		}
	}
	l.main.Bridge.QueueRemoteEvent(l.userLogin, &simplevent.Message[linkedingo.Message]{
		EventMeta: simplevent.EventMeta{
			Type: bridgev2.RemoteEventMessage,
			LogContext: func(c zerolog.Context) zerolog.Context {
				return c.
					Str("update", "commsync_gap_repair").
					Stringer("entity_urn", msg.EntityURN).
					Bool("history", history)
			},
			PortalKey:   key,
			Sender:      l.makeSender(msg.Sender),
			Timestamp:   msg.DeliveredAt.Time,
			StreamOrder: msg.DeliveredAt.UnixMilli(),
		},
		ID:                 msg.MessageID(),
		Data:               msg,
		ConvertMessageFunc: convert,
	})
}

// recentPortals returns the conversations of this login with a message in
// the last gapRepairWindow, newest first, at most gapRepairMaxPortals.
func (l *LinkedInClient) recentPortals(ctx context.Context, now time.Time) ([]networkid.PortalKey, error) {
	ups, err := l.main.Bridge.DB.UserPortal.GetAllForLogin(ctx, l.userLogin.UserLogin)
	if err != nil {
		return nil, err
	}
	type recent struct {
		key  networkid.PortalKey
		last time.Time
	}
	var list []recent
	for _, up := range ups {
		if isPendingPortal(up.Portal.ID) {
			continue
		}
		last, err := l.main.Bridge.DB.Message.GetLastNInPortal(ctx, up.Portal, 1)
		if err != nil {
			return nil, err
		}
		if len(last) == 0 || now.Sub(last[0].Timestamp) > gapRepairWindow {
			continue
		}
		list = append(list, recent{up.Portal, last[0].Timestamp})
	}
	return newestPortals(list, func(r recent) (networkid.PortalKey, time.Time) { return r.key, r.last }), nil
}

// newestPortals sorts by time, newest first, and keeps gapRepairMaxPortals.
func newestPortals[T any](list []T, of func(T) (networkid.PortalKey, time.Time)) []networkid.PortalKey {
	sort.SliceStable(list, func(i, j int) bool {
		_, a := of(list[i])
		_, b := of(list[j])
		return a.After(b)
	})
	keys := make([]networkid.PortalKey, 0, min(len(list), gapRepairMaxPortals))
	for _, item := range list {
		if len(keys) == gapRepairMaxPortals {
			break
		}
		key, _ := of(item)
		keys = append(keys, key)
	}
	return keys
}

// warnOutsideInbox logs, once for each conversation, a changed conversation
// that the sync leaves out because it is not in the inbox. Without this
// line such a conversation is gone without a trace.
func (l *LinkedInClient) warnOutsideInbox(ctx context.Context, conv linkedingo.Conversation) {
	if conv.EntityURN.IsEmpty() || slices.Contains(conv.Categories, "SPAM") {
		return
	}
	l.outsideInboxLock.Lock()
	if l.outsideInbox == nil {
		l.outsideInbox = map[linkedingo.URN]bool{}
	}
	logged := l.outsideInbox[conv.EntityURN]
	if !logged && len(l.outsideInbox) < 1000 {
		l.outsideInbox[conv.EntityURN] = true
	}
	l.outsideInboxLock.Unlock()
	if logged {
		return
	}
	zerolog.Ctx(ctx).Warn().
		Stringer("conversation_urn", conv.EntityURN).
		Strs("categories", conv.Categories).
		Msg("A changed conversation is not in the inbox, so the bridge leaves it out")
}
