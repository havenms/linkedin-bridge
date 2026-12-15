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
// Incoming messages have two paths: the realtime stream, and the catch-up.
// The stream is fast, and it loses messages: a stream can stay open with no
// events, it ends every few minutes, and the computer that carries it can
// sleep for a week. The catch-up is the path that never loses one: each run
// reads every message since the watermark of the login (catchup_pass.go),
// with no age or count cap.
//
// Three triggers run it, in one loop per login:
//
//   - the online edge of the computer (the link gateway's presence stream),
//     so a computer that wakes catches up at once;
//   - every reconnect of the realtime stream;
//   - a safety timer, every catchUpEvery.
//
// After a run that failed (for example, the computer is offline), the next
// one runs after catchUpRetry, and the wait doubles up to catchUpEvery. The
// online edge ends that wait.
//
// A repaired message older than liveRepairMaxAge carries historyContentKey,
// so CommSync files it as history: no badge, no push, no AI run. A repaired
// message that the stream had to deliver counts as missed by the stream; the
// count goes into the bridge state (incomingStateKey), and a warning goes to
// the log.
//
// The loop follows the CommSync rule for retry loops: one scheduler, a stop
// flag that every teardown sets first, and no second timer.

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"slices"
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
	// catchUpEvery is the safety timer: the time between two runs while
	// they succeed.
	catchUpEvery = 5 * time.Minute
	// catchUpRetry is the first wait after a run that failed.
	catchUpRetry = 30 * time.Second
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
	catchUpReasonOnline    = "online"
)

// catchUpLoop runs one function again and again: at once after start, then
// after every, after retry when the last run failed, and at once on a kick.
// Only one run is in flight at a time. Kicks while a run is in flight fold
// into one. The reason only names the trigger in the log: every run is the
// same full catch-up.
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
		failures := 0
		for {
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

// stopIncomingSafetyNet ends the catch-up loop (its stop flag is the first
// write), then the online watch, and then marks the stream down. A
// stream-up time that outlived a disconnect would count a message from the
// gap between two connections as missed by the stream.
func (l *LinkedInClient) stopIncomingSafetyNet() {
	l.catchUps.stop()
	l.onlineWatch.stop()
	l.incoming.streamDown()
}

// onlineWatch kicks the catch-up loop on each online edge of the computer
// that holds the login. One watch per client. A kick after stop does
// nothing, because the loop's stop flag is set first.
type onlineWatch struct {
	mu     sync.Mutex
	cancel context.CancelFunc
	done   chan struct{}
}

// start reads edges until stop. A watch that runs already stays as it is.
func (w *onlineWatch) start(ctx context.Context, edges func(context.Context) <-chan linkedingo.LinkPresence, kick func(linkedingo.LinkPresence)) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.cancel != nil || edges == nil {
		return
	}
	ctx, cancel := context.WithCancel(ctx)
	done := make(chan struct{})
	w.cancel, w.done = cancel, done
	go func() {
		defer close(done)
		for p := range edges(ctx) {
			kick(p)
		}
	}()
}

// stop ends the watch and waits for it.
func (w *onlineWatch) stop() {
	w.mu.Lock()
	cancel, done := w.cancel, w.done
	w.cancel, w.done = nil, nil
	w.mu.Unlock()
	if cancel != nil {
		cancel()
		<-done
	}
}

// watchOnline starts the online watch of this client. A client with no link
// transport (a test) has none.
func (l *LinkedInClient) watchOnline(ctx context.Context) {
	if l.link == nil {
		return
	}
	log := zerolog.Ctx(ctx)
	l.onlineWatch.start(ctx, l.link.OnlineEdges, func(p linkedingo.LinkPresence) {
		log.Info().Str("tunnel", p.Tunnel()).Msg("The computer is online; catching up")
		l.catchUps.kickNow(catchUpReasonOnline)
	})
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
// the loop tries again.
var errCatchUpNotLoggedIn = errors.New("the login has no session yet")

// catchUp is one run of the safety net: the delta of the sync token, then
// catch-up passes (catchup_pass.go) until one ends at a recent start.
func (l *LinkedInClient) catchUp(ctx context.Context, reason string) error {
	if !l.IsLoggedIn() {
		return errCatchUpNotLoggedIn
	}
	log := zerolog.Ctx(ctx).With().Str("action", "commsync_catch_up").Str("reason", reason).Logger()
	ctx = log.WithContext(ctx)

	// The delta keeps the sync token fresh and applies deletions. Its
	// changed conversations go into the pass too, in any folder, so a
	// folder that no list covers still reaches CommSync. The passes do not
	// depend on it: a token that LinkedIn no longer takes only costs a log
	// line.
	convs, err := l.getConversationsBySyncToken(ctx)
	if err != nil {
		if isNotSentLinkError(err) || ctx.Err() != nil {
			return err
		}
		log.Warn().Err(err).Msg("The sync token delta failed; the catch-up reads the lists anyway")
	}
	kept := l.keptDeltaOutsideInbox()
	convs = append(convs, kept...)

	l.catchUpRunLock.Lock()
	defer l.catchUpRunLock.Unlock()
	clock := realClock{}
	state := l.loadCatchUpState()
	if seedCatchUpState(&state, l.syncedBefore(), clock.Now()) {
		log.Info().Time("watermark", state.Watermark.Time).Msg("First catch-up watermark of this login")
		if err := l.saveCatchUpState(ctx, state); err != nil {
			return err
		}
	}
	if l.catchUpFailures == nil {
		l.catchUpFailures = map[string]int{}
	}
	if l.catchUpRefusedLists == nil {
		l.catchUpRefusedLists = map[string]bool{}
	}
	pass := &catchUpPass{
		platform:  linkedInCatchUp{l},
		bridge:    linkedInCatchUp{l},
		clock:     clock,
		log:       log,
		failures:  l.catchUpFailures,
		truncated: &l.catchUpTruncatedLogged,
		refused:   l.catchUpRefusedLists,
		self:      networkid.UserID(l.userID),
	}
	for range catchUpMaxPassesInARow {
		res, err := pass.run(ctx, &state, convs)
		if err == nil {
			l.dropDeltaOutsideInbox(len(kept))
			kept = nil
		}
		convs = nil
		if res.Missed > 0 {
			l.incoming.addMissed(res.Missed, clock.Now())
			log.Warn().
				Int("missed_by_stream", res.Missed).
				Int("delivered", res.Delivered).
				Msg("The realtime stream missed messages; the catch-up brought them")
			l.userLogin.BridgeState.Send(l.connectedState())
		} else if res.Delivered > 0 {
			log.Warn().Int("delivered", res.Delivered).Msg("The catch-up brought messages that the bridge did not have")
		}
		if res.Edited+res.Removed+res.Reactions > 0 {
			log.Info().
				Int("edited", res.Edited).
				Int("removed", res.Removed).
				Int("reactions", res.Reactions).
				Msg("The catch-up brought changes to messages that the bridge had")
		}
		if err != nil {
			return err
		}
		// A pass that resumed an old pass ends at that old start. The time
		// after it needs a pass too, so it runs at once.
		if clock.Now().Sub(res.Start) < catchUpEvery {
			return nil
		}
	}
	return nil
}

// maxDeltaOutsideInbox bounds the conversations that wait for a pass.
const maxDeltaOutsideInbox = 1000

// keptDeltaOutsideInbox copies the changed conversations outside the inbox
// that a delta of the sync token showed since the last full pass.
func (l *LinkedInClient) keptDeltaOutsideInbox() []linkedingo.Conversation {
	l.catchUpLock.Lock()
	defer l.catchUpLock.Unlock()
	return slices.Clone(l.deltaOutsideInbox)
}

// dropDeltaOutsideInbox drops the first n kept conversations after a full
// pass read them. A delta can add more in the meantime.
func (l *LinkedInClient) dropDeltaOutsideInbox(n int) {
	l.catchUpLock.Lock()
	defer l.catchUpLock.Unlock()
	l.deltaOutsideInbox = slices.Delete(l.deltaOutsideInbox, 0, min(n, len(l.deltaOutsideInbox)))
}

// syncedBefore is true when the bridge synced this login before: a login
// from before the watermark existed.
func (l *LinkedInClient) syncedBefore() bool {
	return !l.userLogin.Metadata.(*UserLoginMetadata).ConversationsSyncedUpTo.IsZero()
}

// catchUpBox holds the catch-up state in the login metadata. Its lock
// guards every read and write of the state, also the JSON that a
// login.Save on any goroutine writes. NewClient sets the box once, before
// a goroutine of the login runs, so the field itself never changes later.
type catchUpBox struct {
	mu    sync.Mutex
	state catchUpState
}

func (b *catchUpBox) MarshalJSON() ([]byte, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return json.Marshal(b.state)
}

func (b *catchUpBox) UnmarshalJSON(data []byte) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	return json.Unmarshal(data, &b.state)
}

func (b *catchUpBox) load() catchUpState {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.state.clone()
}

func (b *catchUpBox) store(state catchUpState) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.state = state.clone()
}

// loadCatchUpState copies the catch-up state out of the login metadata.
func (l *LinkedInClient) loadCatchUpState() catchUpState {
	return l.catchUpBox().load()
}

// saveCatchUpState writes the catch-up state to the login metadata.
func (l *LinkedInClient) saveCatchUpState(ctx context.Context, state catchUpState) error {
	l.catchUpBox().store(state)
	return l.userLogin.Save(ctx)
}

// catchUpBox returns the box of the login. NewClient sets it; a box made
// here serves a client that a test built by hand.
func (l *LinkedInClient) catchUpBox() *catchUpBox {
	meta := l.userLogin.Metadata.(*UserLoginMetadata)
	if meta.CatchUp == nil {
		meta.CatchUp = &catchUpBox{}
	}
	return meta.CatchUp
}

// linkedInCatchUp is the catch-up seam over LinkedIn and the bridge.
type linkedInCatchUp struct{ l *LinkedInClient }

func (c linkedInCatchUp) conversations(ctx context.Context, category, cursor string) ([]linkedingo.Conversation, string, error) {
	page, err := c.l.client.GetConversationsPageIn(ctx, category, cursor)
	if err != nil || page == nil {
		return nil, "", err
	}
	return page.Elements, page.Metadata.NextCursor, nil
}

func (c linkedInCatchUp) messagesBefore(ctx context.Context, conv linkedingo.URN, before time.Time, count int) ([]linkedingo.Message, error) {
	page, err := c.l.client.GetMessagesBefore(ctx, conv, before, count)
	if err != nil || page == nil {
		return nil, err
	}
	return page.Elements, nil
}

func (c linkedInCatchUp) room(ctx context.Context, conv linkedingo.Conversation) (networkid.PortalKey, bool, time.Time, error) {
	key := c.l.makePortalKey(conv)
	if isPendingPortal(key.ID) {
		return key, false, time.Time{}, nil
	}
	portal, err := c.l.main.Bridge.GetExistingPortalByKey(ctx, key)
	if err != nil || portal == nil || portal.MXID == "" {
		return key, false, time.Time{}, err
	}
	oldest, err := c.l.main.Bridge.DB.Message.GetFirstPortalMessage(ctx, key)
	if err != nil {
		return key, false, time.Time{}, err
	}
	if oldest == nil {
		return key, true, time.Time{}, nil
	}
	return key, true, oldest.Timestamp, nil
}

func (c linkedInCatchUp) open(ctx context.Context, conv linkedingo.Conversation) (bool, error) {
	var handled []<-chan struct{}
	c.l.handleConversationsIn(ctx, []linkedingo.Conversation{conv}, new(int), &handled, true)
	if len(handled) == 0 {
		return false, nil
	}
	if !waitForConversationsHandled(ctx, *zerolog.Ctx(ctx), handled) {
		if ctx.Err() != nil {
			return false, ctx.Err()
		}
		return false, errors.New("the new conversation was not handled in time")
	}
	return true, nil
}

func (c linkedInCatchUp) reactors(ctx context.Context, msg linkedingo.URN, emoji string) ([]networkid.UserID, error) {
	page, err := c.l.client.GetReactors(ctx, msg, emoji)
	if err != nil || page == nil {
		return nil, err
	}
	out := make([]networkid.UserID, 0, len(page.Elements))
	for _, reactor := range page.Elements {
		if id := reactor.EntityURN.ID(); id != "" {
			out = append(out, networkid.UserID(id))
		}
	}
	return out, nil
}

func (c linkedInCatchUp) held(ctx context.Context, key networkid.PortalKey, msg linkedingo.Message) (heldMessage, error) {
	db := c.l.main.Bridge.DB
	parts, err := db.Message.GetAllPartsByID(ctx, key.Receiver, msg.MessageID())
	if err != nil || len(parts) == 0 {
		return heldMessage{}, err
	}
	held := heldMessage{Known: true}
	// An edit of a message in more than one part cannot be applied, as in
	// the realtime path, so the pass does not ask for one.
	if msg.MessageBodyRenderFormat == linkedingo.MessageBodyRenderFormatEdited && len(parts) == 1 {
		editHash, err := getEditHash(msg)
		if err != nil {
			return heldMessage{}, err
		}
		meta, _ := parts[0].Metadata.(*MessageMetadata)
		held.Stale = meta == nil || !bytes.Equal(meta.EditHash, editHash)
	}
	reactions, err := db.Reaction.GetAllToMessage(ctx, key.Receiver, msg.MessageID())
	if err != nil {
		return heldMessage{}, err
	}
	for _, r := range reactions {
		emoji := string(r.EmojiID)
		if emoji == "" {
			emoji = r.Emoji
		}
		if held.Reactions == nil {
			held.Reactions = map[string][]networkid.UserID{}
		}
		held.Reactions[emoji] = append(held.Reactions[emoji], r.SenderID)
	}
	return held, nil
}

// trackedMeta returns the event meta of a catch-up change, and the channel
// that closes when the bridge handled the event.
func trackedMeta(key networkid.PortalKey, kind string, msg linkedingo.Message, typ bridgev2.RemoteEventType, sender bridgev2.EventSender) (simplevent.EventMeta, chan struct{}, func(bridgev2.EventHandlingResult)) {
	handled := make(chan struct{})
	closeHandled := sync.OnceFunc(func() { close(handled) })
	meta := simplevent.EventMeta{
		Type:           typ,
		PortalKey:      key,
		Sender:         sender,
		PostHandleFunc: func(context.Context, *bridgev2.Portal) { closeHandled() },
		LogContext: func(c zerolog.Context) zerolog.Context {
			return c.Str("update", "commsync_catch_up_"+kind).Stringer("entity_urn", msg.EntityURN)
		},
	}
	done := func(res bridgev2.EventHandlingResult) {
		if !res.Queued && !res.Success {
			closeHandled()
		}
	}
	return meta, handled, done
}

func (c linkedInCatchUp) edit(ctx context.Context, key networkid.PortalKey, msg linkedingo.Message) <-chan struct{} {
	meta, handled, done := trackedMeta(key, "edit", msg, bridgev2.RemoteEventEdit, c.l.makeSender(msg.Sender))
	done(c.l.main.Bridge.QueueRemoteEvent(c.l.userLogin, &simplevent.Message[linkedingo.Message]{
		EventMeta:       meta,
		ID:              msg.MessageID(),
		TargetMessage:   msg.MessageID(),
		Data:            msg,
		ConvertEditFunc: c.l.convertEditToMatrix,
	}))
	return handled
}

func (c linkedInCatchUp) remove(ctx context.Context, key networkid.PortalKey, msg linkedingo.Message) <-chan struct{} {
	meta, handled, done := trackedMeta(key, "remove", msg, bridgev2.RemoteEventMessageRemove, c.l.makeSender(msg.Sender))
	done(c.l.main.Bridge.QueueRemoteEvent(c.l.userLogin, &simplevent.MessageRemove{
		EventMeta:     meta,
		TargetMessage: msg.MessageID(),
	}))
	return handled
}

func (c linkedInCatchUp) react(ctx context.Context, key networkid.PortalKey, msg linkedingo.Message, emoji string, sender networkid.UserID, add bool) <-chan struct{} {
	typ := bridgev2.RemoteEventReaction
	if !add {
		typ = bridgev2.RemoteEventReactionRemove
	}
	who := bridgev2.EventSender{
		Sender:      sender,
		SenderLogin: networkid.UserLoginID(sender),
		IsFromMe:    string(sender) == string(c.l.userID),
	}
	meta, handled, done := trackedMeta(key, "reaction", msg, typ, who)
	done(c.l.main.Bridge.QueueRemoteEvent(c.l.userLogin, &simplevent.Reaction{
		EventMeta:     meta,
		EmojiID:       networkid.EmojiID(emoji),
		Emoji:         emoji,
		TargetMessage: msg.MessageID(),
	}))
	return handled
}

func (c linkedInCatchUp) deliver(ctx context.Context, key networkid.PortalKey, msg linkedingo.Message, history bool) <-chan struct{} {
	return c.l.queueRepairedMessage(ctx, key, msg, history)
}

func (c linkedInCatchUp) ackedByStream(msg linkedingo.Message) bool {
	return c.l.wasDeliveredByStream(msg.EntityURN)
}

func (c linkedInCatchUp) missedByStream(deliveredAt, now time.Time) bool {
	return c.l.incoming.missedByStreamAt(deliveredAt, now)
}

func (c linkedInCatchUp) saveState(ctx context.Context, state catchUpState) error {
	return c.l.saveCatchUpState(ctx, state)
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
// both missed. It never creates a portal. The channel closes when the
// bridge handled the message, or at once when the bridge did not take it.
func (l *LinkedInClient) queueRepairedMessage(ctx context.Context, key networkid.PortalKey, msg linkedingo.Message, history bool) <-chan struct{} {
	handled := make(chan struct{})
	closeHandled := sync.OnceFunc(func() { close(handled) })
	// Not convertUnbridgedEditToMatrix: it refuses an edited message when a
	// newer message is in the room, and a catch-up fills exactly that gap.
	// convertToMatrix stamps the edit hash of an edited message.
	convert := l.convertToMatrix
	if history {
		inner := convert
		convert = func(ctx context.Context, portal *bridgev2.Portal, intent bridgev2.MatrixAPI, msg linkedingo.Message) (*bridgev2.ConvertedMessage, error) {
			cm, err := inner(ctx, portal, intent, msg)
			markHistory(cm)
			return cm, err
		}
	}
	res := l.main.Bridge.QueueRemoteEvent(l.userLogin, &simplevent.Message[linkedingo.Message]{
		EventMeta: simplevent.EventMeta{
			Type:           bridgev2.RemoteEventMessage,
			PostHandleFunc: func(context.Context, *bridgev2.Portal) { closeHandled() },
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
	if !res.Queued && !res.Success {
		// The bridge dropped it before a room took it. The pass checks the
		// database next, and tries the conversation again.
		closeHandled()
	}
	return handled
}
