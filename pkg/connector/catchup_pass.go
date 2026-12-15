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

// The catch-up pass: every message since the watermark, with no cap.
//
// The watermark is the time of the last full catch-up of a login: every
// message that LinkedIn delivered at or before it is in the database, as
// LinkedIn shows it now. It lives in the login metadata (catchUpState), so
// a restart, a crash, or a computer that stays offline for a year changes
// nothing.
//
// One pass:
//
//  1. Reads each conversation list of catchUpCategories (the inbox, Other,
//     the message requests, the archive), newest activity first, page by
//     page, until a page holds no conversation with activity after the
//     watermark. Then it reads each changed conversation of the sync-token
//     delta that no list held.
//  2. For each such conversation, reads its messages newest first, page by
//     page, until a page reaches back past the watermark or the conversation
//     starts. It stops on time, never on the first known message: a reply
//     that the stream missed can sit behind a newer message of our own.
//  3. Queues each message that the database does not hold, oldest first,
//     waits until the bridge handled it, and checks that the database holds
//     it now.
//  4. Brings each message that the database holds in line with LinkedIn,
//     on the pages it read anyway: an unsent message is removed, an edit
//     that the room does not show is applied, and the reactions of each
//     emoji match LinkedIn's count (the reactors are read only for an emoji
//     whose count differs). Then it checks the database again.
//  5. Moves the watermark to the start of the pass (less streamGrace) only
//     after every conversation succeeded.
//
// A crash, an offline computer, or a stop in the middle keeps the pass in
// the metadata: its start, its watermark, and the conversations it
// finished. The pass saves itself after each conversation, so a process
// that dies keeps all but the conversation it was on. The next run resumes
// it. A message that was queued but not yet handled at the crash is not in
// the database, so the resumed pass queues it again. A message that the
// database holds is never queued twice.
//
// The pass waits catchUpPace between two requests, and after a 429 it
// waits from catchUpRateWait up to catchUpRateWaitMax and tries the same
// request again, as often as it takes. So a long absence costs time, never
// messages.

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"slices"
	"sort"
	"time"

	"github.com/rs/zerolog"
	"go.mau.fi/util/jsontime"
	"maunium.net/go/mautrix/bridgev2/networkid"

	"go.mau.fi/mautrix-linkedin/pkg/linkedingo"
)

const (
	// catchUpPageSize is the number of messages in one page read.
	catchUpPageSize = 20
	// catchUpSkew is how far before the watermark a pass reads, for the
	// clock of LinkedIn against the clock of the bridge.
	catchUpSkew = 5 * time.Minute
	// catchUpPace is the wait between two requests of a pass.
	catchUpPace = time.Second
	// catchUpRateWait and catchUpRateWaitMax bound the wait after a 429.
	catchUpRateWait    = time.Minute
	catchUpRateWaitMax = 15 * time.Minute
	// catchUpSaveWait bounds a save of the pass that runs after a stop.
	catchUpSaveWait = 10 * time.Second
	// catchUpHandleWait is the longest wait for the bridge to handle the
	// events that a pass queued for one conversation.
	catchUpHandleWait = 5 * time.Minute
	// catchUpGiveUp is the number of passes in a row that can fail on one
	// conversation before the pass logs it and goes on without it. Without
	// it, one broken conversation would hold the watermark forever.
	catchUpGiveUp = 3
	// catchUpFirstLookback is how far back the first pass of a login reads
	// when the bridge synced the login before this code existed.
	catchUpFirstLookback = 30 * 24 * time.Hour
	// catchUpMaxPassesInARow is the most passes that one run makes. A pass
	// that resumed an old pass ends at the start of that old pass, so the
	// run makes another pass at once for the time after it.
	catchUpMaxPassesInARow = 3
	// catchUpMainCategory is the list that must answer. Another list that
	// LinkedIn refuses is logged once and skipped.
	catchUpMainCategory = "PRIMARY_INBOX"
)

// catchUpCategories are the conversation lists that a pass reads, each with
// the same paging rule. Upstream reads only PRIMARY_INBOX. INBOX carries the
// message requests (upstream bridges them from INBOX conversations with the
// state PENDING) and Other (SECONDARY_INBOX). PRIMARY_INBOX and
// SECONDARY_INBOX are read on their own too, so a change in what LinkedIn
// files under INBOX costs one request a pass, never a conversation. ARCHIVE
// holds the archived conversations. SPAM is never read.
var catchUpCategories = []string{catchUpMainCategory, "SECONDARY_INBOX", "INBOX", "ARCHIVE"}

// catchUpState is the catch-up state of one login, in the login metadata.
type catchUpState struct {
	// Watermark: every message delivered at or before it is in the database.
	Watermark jsontime.UnixMilli `json:"watermark,omitempty"`
	// Pass is the pass in progress, or nil.
	Pass *catchUpPassState `json:"pass,omitempty"`
}

// catchUpPassState is one pass in progress.
type catchUpPassState struct {
	// Start is the time the pass started. The watermark moves to it, less
	// streamGrace, when the pass ends.
	Start jsontime.UnixMilli `json:"start"`
	// From is the watermark that the pass reads back to.
	From jsontime.UnixMilli `json:"from"`
	// Done holds the conversations that the pass finished.
	Done []string `json:"done,omitempty"`
}

func (s catchUpState) clone() catchUpState {
	if s.Pass != nil {
		p := *s.Pass
		p.Done = slices.Clone(p.Done)
		s.Pass = &p
	}
	return s
}

// catchUpPlatform is LinkedIn, as a pass sees it.
type catchUpPlatform interface {
	// conversations returns one page of a conversation list, newest
	// activity first, and the cursor of the next page ("" at the end).
	conversations(ctx context.Context, category, cursor string) ([]linkedingo.Conversation, string, error)
	// messagesBefore returns up to count messages of a conversation that
	// LinkedIn delivered before the time, newest first or in any order.
	messagesBefore(ctx context.Context, conv linkedingo.URN, before time.Time, count int) ([]linkedingo.Message, error)
	// reactors returns the senders of one emoji on one message.
	reactors(ctx context.Context, msg linkedingo.URN, emoji string) ([]networkid.UserID, error)
}

// heldMessage is what the database holds of one message.
type heldMessage struct {
	Known bool
	// Stale is true when LinkedIn shows an edit that the room does not show.
	Stale bool
	// Reactions holds the senders of each emoji in the room.
	Reactions map[string][]networkid.UserID
}

// catchUpBridge is the bridge, as a pass sees it.
type catchUpBridge interface {
	// room returns the room of a conversation. ok is false when the bridge
	// has no room for it. oldest is the time of the oldest message of the
	// room, or zero.
	room(ctx context.Context, conv linkedingo.Conversation) (key networkid.PortalKey, ok bool, oldest time.Time, err error)
	// open hands a new conversation to the sync and waits until its room
	// exists. It returns false when the bridge makes no room for it.
	open(ctx context.Context, conv linkedingo.Conversation) (bool, error)
	// held reads what the database holds of the message.
	held(ctx context.Context, key networkid.PortalKey, msg linkedingo.Message) (heldMessage, error)
	// deliver queues a message. The channel closes when the bridge handled it.
	deliver(ctx context.Context, key networkid.PortalKey, msg linkedingo.Message, history bool) <-chan struct{}
	// edit queues the current edit of a message that the room holds.
	edit(ctx context.Context, key networkid.PortalKey, msg linkedingo.Message) <-chan struct{}
	// remove queues the removal of an unsent message.
	remove(ctx context.Context, key networkid.PortalKey, msg linkedingo.Message) <-chan struct{}
	// react queues a reaction of sender, or its removal.
	react(ctx context.Context, key networkid.PortalKey, msg linkedingo.Message, emoji string, sender networkid.UserID, add bool) <-chan struct{}
	// ackedByStream is true for a message that the stream delivered a moment
	// ago. Such a message is not a miss of the stream.
	ackedByStream(msg linkedingo.Message) bool
	// missedByStream is true for a message that the stream had to deliver.
	missedByStream(deliveredAt, now time.Time) bool
	// saveState writes the catch-up state to the login metadata.
	saveState(ctx context.Context, state catchUpState) error
}

// catchUpClock is the clock of a pass. Tests use a fake one.
type catchUpClock interface {
	Now() time.Time
	// Sleep waits d, or until ctx ends.
	Sleep(ctx context.Context, d time.Duration) error
}

type realClock struct{}

func (realClock) Now() time.Time { return time.Now() }

func (realClock) Sleep(ctx context.Context, d time.Duration) error {
	if d <= 0 {
		return ctx.Err()
	}
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-t.C:
		return nil
	}
}

// catchUpResult counts what one pass did.
type catchUpResult struct {
	Start         time.Time
	Conversations int
	Requests      int
	Delivered     int
	Missed        int
	Edited        int
	Removed       int
	Reactions     int
	Skipped       int
	// Stored counts the queued messages that the database holds after a
	// wait that ran out: the progress of a conversation that failed.
	Stored int
	// Complete is true when the pass ended and moved the watermark.
	Complete bool
}

func (r *catchUpResult) add(o catchUpResult) {
	r.Delivered += o.Delivered
	r.Missed += o.Missed
	r.Edited += o.Edited
	r.Removed += o.Removed
	r.Reactions += o.Reactions
}

// errMessageNotStored ends the work on one conversation: the bridge handled
// a queued event, but the database does not show it.
var errMessageNotStored = errors.New("the bridge handled an event but the database does not show it")

// catchUpPass runs one pass. failures counts, across passes, the passes in
// a row that failed on each conversation.
type catchUpPass struct {
	platform catchUpPlatform
	bridge   catchUpBridge
	clock    catchUpClock
	log      zerolog.Logger
	failures map[string]int
	// truncated is set once a conversation shows that LinkedIn no longer
	// returns history that the bridge once had. It is logged once.
	truncated *bool
	// refused holds the lists that LinkedIn refused. Each is logged once.
	refused map[string]bool
	// self is the LinkedIn user of the login, for its own reactions.
	self networkid.UserID

	requests int
	lastReq  time.Time
	// handleWait overrides the wait for the bridge in a test.
	handleWait func(events int) time.Duration
}

// run runs the pass in state.Pass, or starts one. extra holds changed
// conversations from the sync-token delta. It changes state and saves it at
// each checkpoint. An error leaves the pass in state, so the next run
// resumes it.
func (p *catchUpPass) run(ctx context.Context, state *catchUpState, extra []linkedingo.Conversation) (catchUpResult, error) {
	if p.refused == nil {
		p.refused = map[string]bool{}
	}
	if state.Pass == nil {
		state.Pass = &catchUpPassState{Start: jsontime.UM(p.clock.Now()), From: state.Watermark}
		if err := p.bridge.saveState(ctx, state.clone()); err != nil {
			return catchUpResult{}, fmt.Errorf("save the pass: %w", err)
		}
	}
	pass := state.Pass
	start := pass.Start.Time
	res := catchUpResult{Start: start}
	readFrom := pass.From.Add(-catchUpSkew)
	newest := start.Add(-streamGrace)
	done := map[string]bool{}
	// tried holds the conversations that this run read, so a conversation
	// in more than one list costs one read and one failure.
	tried := map[string]bool{}
	for _, id := range pass.Done {
		done[id] = true
	}
	log := p.log.With().Time("pass_start", start).Time("watermark", pass.From.Time).Logger()
	log.Info().Int("done_before", len(done)).Msg("Catch-up pass")

	complete := true
	// checkpoint also runs after a stop, so it does not use the context of
	// the run.
	checkpoint := func() error {
		saveCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), catchUpSaveWait)
		defer cancel()
		return p.bridge.saveState(saveCtx, state.clone())
	}
	// handle catches up one changed conversation. It returns an error only
	// when the run must stop.
	handle := func(conv linkedingo.Conversation) error {
		id := conv.EntityURN.String()
		if conv.EntityURN.IsEmpty() || done[id] || tried[id] || slices.Contains(conv.Categories, "SPAM") {
			return nil
		}
		tried[id] = true
		res.Conversations++
		got, err := p.conversation(ctx, conv, readFrom, newest)
		res.add(got)
		if err != nil {
			if ctx.Err() != nil {
				_ = checkpoint()
				return ctx.Err()
			}
			if isNotSentLinkError(err) {
				_ = checkpoint()
				return err
			}
			if got.Stored > 0 {
				// The conversation moves forward, only slower than the wait. It
				// is no failure, so it can never reach the give-up rule.
				delete(p.failures, id)
				complete = false
				log.Warn().Err(err).Str("conversation_urn", id).Int("stored", got.Stored).
					Msg("A conversation is still catching up; the next pass goes on with it")
				return nil
			}
			p.failures[id]++
			if p.failures[id] < catchUpGiveUp {
				complete = false
				log.Err(err).Str("conversation_urn", id).Int("failures", p.failures[id]).
					Msg("Failed to catch up a conversation; the next pass tries it again")
				return nil
			}
			res.Skipped++
			log.Error().Err(err).Str("conversation_urn", id).Int("failures", p.failures[id]).
				Msg("A conversation failed in every pass; the catch-up goes on without it")
		}
		delete(p.failures, id)
		done[id] = true
		pass.Done = append(pass.Done, id)
		if err := checkpoint(); err != nil {
			log.Err(err).Msg("Failed to save the catch-up pass")
		}
		return nil
	}
	changed := func(conv linkedingo.Conversation) bool {
		return !conv.LastActivityAt.IsZero() && conv.LastActivityAt.After(readFrom)
	}

	for _, category := range catchUpCategories {
		if p.refused[category] {
			continue
		}
		var cursor string
		seenCursors := map[string]bool{}
		for {
			var page []linkedingo.Conversation
			var next string
			err := p.request(ctx, func() (err error) {
				page, next, err = p.platform.conversations(ctx, category, cursor)
				return err
			})
			if err != nil {
				if category != catchUpMainCategory && isRefusedList(err) {
					p.refused[category] = true
					log.Warn().Err(err).Str("category", category).
						Msg("LinkedIn refuses this conversation list; the catch-up reads the others")
					break
				}
				_ = checkpoint()
				return res, err
			}
			recent := false
			for _, conv := range page {
				if !changed(conv) {
					continue
				}
				recent = true
				if err := handle(conv); err != nil {
					return res, err
				}
			}
			if !recent || len(page) == 0 || next == "" {
				break
			}
			if seenCursors[next] {
				// LinkedIn gave a cursor twice. The pass cannot prove that it saw
				// every conversation, so it does not move the watermark.
				log.Warn().Str("category", category).Msg("The conversation list stopped advancing")
				complete = false
				break
			}
			seenCursors[next] = true
			cursor = next
		}
	}
	for _, conv := range extra {
		if changed(conv) {
			if err := handle(conv); err != nil {
				return res, err
			}
		}
	}
	res.Requests = p.requests
	if !complete {
		if err := checkpoint(); err != nil {
			log.Err(err).Msg("Failed to save the catch-up pass")
		}
		return res, errCatchUpIncomplete
	}
	if newest.After(state.Watermark.Time) {
		state.Watermark = jsontime.UM(newest)
	}
	state.Pass = nil
	if err := p.bridge.saveState(ctx, state.clone()); err != nil {
		return res, fmt.Errorf("save the watermark: %w", err)
	}
	res.Complete = true
	log.Info().
		Int("conversations", res.Conversations).
		Int("requests", res.Requests).
		Int("delivered", res.Delivered).
		Int("edited", res.Edited).
		Int("removed", res.Removed).
		Int("reactions", res.Reactions).
		Int("skipped", res.Skipped).
		Time("new_watermark", state.Watermark.Time).
		Msg("Catch-up pass done")
	return res, nil
}

// isRefusedList is true when LinkedIn refused a conversation list as a bad
// request: a category that it does not know.
func isRefusedList(err error) bool {
	code := responseStatusCode(err)
	return code == http.StatusBadRequest || code == http.StatusNotFound || code == http.StatusUnprocessableEntity
}

// errCatchUpIncomplete ends a run whose pass did not finish every
// conversation. The loop tries again soon, and the pass resumes.
var errCatchUpIncomplete = errors.New("the catch-up pass did not finish every conversation")

// reactionFix is the reactions of one message that the room must change.
type reactionFix struct {
	msg   linkedingo.Message
	emoji string
	have  []networkid.UserID
	want  []networkid.UserID
	// partial is true when LinkedIn named fewer reactors than it counts.
	// Then the pass only adds, because it cannot prove a removal.
	partial bool
}

// errNoReactors ends the work on one conversation: LinkedIn counts a
// reaction but names nobody. The next pass tries again.
var errNoReactors = errors.New("LinkedIn counts a reaction but returned no reactors")

// conversation catches up one conversation: every message delivered after
// readFrom and at or before newest that the database does not hold, and
// every change of a message that the database holds on the pages it reads.
func (p *catchUpPass) conversation(ctx context.Context, conv linkedingo.Conversation, readFrom, newest time.Time) (res catchUpResult, err error) {
	key, ok, oldest, err := p.bridge.room(ctx, conv)
	if err != nil {
		return res, err
	}
	if !ok {
		opened, err := p.bridge.open(ctx, conv)
		if err != nil || !opened {
			return res, err
		}
		if key, ok, oldest, err = p.bridge.room(ctx, conv); err != nil || !ok {
			return res, err
		}
	}

	seen := map[networkid.MessageID]bool{}
	var gap, removes, edits []linkedingo.Message
	type reactionCheck struct {
		msg  linkedingo.Message
		held map[string][]networkid.UserID
	}
	var reactionChecks []reactionCheck
	var earliest time.Time
	reachedStart := false
	anchor := p.clock.Now()
	for {
		var page []linkedingo.Message
		err := p.request(ctx, func() (err error) {
			page, err = p.platform.messagesBefore(ctx, conv.EntityURN, anchor, catchUpPageSize)
			return err
		})
		if err != nil {
			return res, err
		}
		fresh := 0
		pageOldest := time.Time{}
		for _, msg := range page {
			if msg.EntityURN.IsEmpty() || msg.DeliveredAt.IsZero() || seen[msg.MessageID()] {
				continue
			}
			seen[msg.MessageID()] = true
			fresh++
			at := msg.DeliveredAt.Time
			if pageOldest.IsZero() || at.Before(pageOldest) {
				pageOldest = at
			}
			if earliest.IsZero() || at.Before(earliest) {
				earliest = at
			}
			if at.After(newest) {
				continue // the stream and the next pass own it
			}
			held, err := p.bridge.held(ctx, key, msg)
			if err != nil {
				return res, err
			}
			if !held.Known {
				// A message that the stream delivered but the database does not
				// hold yet goes in too: its handling is slow or failed. bridgev2
				// drops the second copy when the first one lands.
				if wantedInCatchUp(msg, readFrom, newest) {
					gap = append(gap, msg)
				}
				continue
			}
			if msg.MessageBodyRenderFormat == linkedingo.MessageBodyRenderFormatRecalled {
				removes = append(removes, msg)
				continue
			}
			if held.Stale {
				edits = append(edits, msg)
			}
			if reactionsDiffer(msg.ReactionSummaries, held.Reactions, p.self) {
				reactionChecks = append(reactionChecks, reactionCheck{msg, held.Reactions})
			}
		}
		if len(page) < catchUpPageSize {
			reachedStart = true
			break
		}
		if fresh == 0 || !pageOldest.After(readFrom) || !pageOldest.Before(anchor) {
			break
		}
		anchor = pageOldest
	}
	if reachedStart && !earliest.IsZero() && earliest.After(readFrom) &&
		!oldest.IsZero() && oldest.After(readFrom) && oldest.Before(earliest) && !*p.truncated {
		*p.truncated = true
		p.log.Warn().
			Str("conversation_urn", conv.EntityURN.String()).
			Time("oldest_in_bridge", oldest).
			Time("oldest_from_linkedin", earliest).
			Msg("LinkedIn no longer returns old messages that the bridge once had; the catch-up reads what it returns")
	}

	// The reactors, only for an emoji whose count differs.
	var fixes []reactionFix
	for _, rc := range reactionChecks {
		for _, emoji := range reactionEmojis(rc.msg.ReactionSummaries, rc.held) {
			count := summaryCount(rc.msg.ReactionSummaries, emoji)
			if !emojiDiffers(rc.msg.ReactionSummaries, rc.held, emoji, p.self) {
				continue
			}
			var want []networkid.UserID
			if count > 0 {
				err := p.request(ctx, func() (err error) {
					want, err = p.platform.reactors(ctx, rc.msg.EntityURN, emoji)
					return err
				})
				if err != nil {
					return res, err
				}
				if len(want) == 0 {
					return res, fmt.Errorf("%w: %s %s", errNoReactors, rc.msg.EntityURN, emoji)
				}
			}
			fixes = append(fixes, reactionFix{rc.msg, emoji, rc.held[emoji], want, len(want) < count})
		}
	}

	if len(gap) > 0 {
		sort.SliceStable(gap, func(i, j int) bool { return gap[i].DeliveredAt.Before(gap[j].DeliveredAt.Time) })
		now := p.clock.Now()
		handled := make([]<-chan struct{}, 0, len(gap))
		for _, msg := range gap {
			if !p.bridge.ackedByStream(msg) && p.bridge.missedByStream(msg.DeliveredAt.Time, now) {
				res.Missed++
			}
			handled = append(handled, p.bridge.deliver(ctx, key, msg, isHistoryRepair(msg.DeliveredAt.Time, now)))
		}
		if err := p.waitHandled(ctx, handled); err != nil {
			if ctx.Err() == nil {
				for _, msg := range gap {
					if held, herr := p.bridge.held(ctx, key, msg); herr == nil && held.Known {
						res.Stored++
					}
				}
			}
			return res, err
		}
		for _, msg := range gap {
			if err := p.expect(ctx, key, msg, func(h heldMessage) bool { return h.Known }); err != nil {
				return res, err
			}
		}
		res.Delivered = len(gap)
	}

	var handled []<-chan struct{}
	for _, msg := range removes {
		handled = append(handled, p.bridge.remove(ctx, key, msg))
	}
	for _, msg := range edits {
		handled = append(handled, p.bridge.edit(ctx, key, msg))
	}
	for _, fix := range fixes {
		have := map[networkid.UserID]bool{}
		for _, sender := range fix.have {
			have[sender] = true
		}
		want := map[networkid.UserID]bool{}
		for _, sender := range fix.want {
			want[sender] = true
			if !have[sender] {
				handled = append(handled, p.bridge.react(ctx, key, fix.msg, fix.emoji, sender, true))
				res.Reactions++
			}
		}
		for sender := range have {
			if !want[sender] && !fix.partial {
				handled = append(handled, p.bridge.react(ctx, key, fix.msg, fix.emoji, sender, false))
				res.Reactions++
			}
		}
	}
	if len(handled) == 0 {
		return res, nil
	}
	if err := p.waitHandled(ctx, handled); err != nil {
		return res, err
	}
	for _, msg := range removes {
		if err := p.expect(ctx, key, msg, func(h heldMessage) bool { return !h.Known }); err != nil {
			return res, err
		}
	}
	for _, msg := range edits {
		if err := p.expect(ctx, key, msg, func(h heldMessage) bool { return !h.Stale }); err != nil {
			return res, err
		}
	}
	for _, fix := range fixes {
		ok := func(h heldMessage) bool {
			if fix.partial {
				return containsSenders(h.Reactions[fix.emoji], fix.want)
			}
			return sameSenders(h.Reactions[fix.emoji], fix.want)
		}
		if err := p.expect(ctx, key, fix.msg, ok); err != nil {
			return res, err
		}
	}
	res.Removed, res.Edited = len(removes), len(edits)
	return res, nil
}

// expect checks the database after the bridge handled an event.
func (p *catchUpPass) expect(ctx context.Context, key networkid.PortalKey, msg linkedingo.Message, ok func(heldMessage) bool) error {
	held, err := p.bridge.held(ctx, key, msg)
	if err != nil {
		return err
	}
	if !ok(held) {
		return fmt.Errorf("%w: %s", errMessageNotStored, msg.EntityURN)
	}
	return nil
}

func summaryCount(summaries []linkedingo.ReactionSummary, emoji string) int {
	for _, s := range summaries {
		if s.Emoji == emoji {
			return s.Count
		}
	}
	return 0
}

// reactionEmojis lists every emoji on LinkedIn or in the room.
func reactionEmojis(summaries []linkedingo.ReactionSummary, held map[string][]networkid.UserID) []string {
	var out []string
	for _, s := range summaries {
		if s.Emoji != "" && !slices.Contains(out, s.Emoji) {
			out = append(out, s.Emoji)
		}
	}
	for emoji := range held {
		if !slices.Contains(out, emoji) {
			out = append(out, emoji)
		}
	}
	sort.Strings(out)
	return out
}

// reactionsDiffer is true when any emoji differs (emojiDiffers). The pass
// reads the reactors only for an emoji that differs.
func reactionsDiffer(summaries []linkedingo.ReactionSummary, held map[string][]networkid.UserID, self networkid.UserID) bool {
	for _, emoji := range reactionEmojis(summaries, held) {
		if emojiDiffers(summaries, held, emoji, self) {
			return true
		}
	}
	return false
}

// emojiDiffers is true when LinkedIn's count of the emoji differs from the
// room, or when LinkedIn's "you reacted" differs from the room. A swap of
// two other reactors with an equal count is not seen.
func emojiDiffers(summaries []linkedingo.ReactionSummary, held map[string][]networkid.UserID, emoji string, self networkid.UserID) bool {
	var viewer bool
	for _, s := range summaries {
		if s.Emoji == emoji {
			viewer = s.ViewerReacted
		}
	}
	return summaryCount(summaries, emoji) != len(held[emoji]) ||
		self != "" && viewer != slices.Contains(held[emoji], self)
}

func containsSenders(have, want []networkid.UserID) bool {
	for _, sender := range want {
		if !slices.Contains(have, sender) {
			return false
		}
	}
	return true
}

func sameSenders(a, b []networkid.UserID) bool {
	if len(a) != len(b) {
		return false
	}
	a, b = slices.Clone(a), slices.Clone(b)
	slices.Sort(a)
	slices.Sort(b)
	return slices.Equal(a, b)
}

// wantedInCatchUp is true for a message that a pass owns: a real message
// delivered after readFrom and at or before newest. A younger message
// belongs to the stream and the next pass, because the bridge can still be
// writing the row of a send of our own.
func wantedInCatchUp(msg linkedingo.Message, readFrom, newest time.Time) bool {
	switch msg.MessageBodyRenderFormat {
	case linkedingo.MessageBodyRenderFormatRecalled, linkedingo.MessageBodyRenderFormatSystem:
		return false
	}
	return msg.DeliveredAt.After(readFrom) && !msg.DeliveredAt.After(newest)
}

// waitHandled waits until the bridge handled every queued event.
func (p *catchUpPass) waitHandled(ctx context.Context, handled []<-chan struct{}) error {
	// A long backlog takes longer: a send to the room and a media download
	// for each message.
	wait := catchUpHandleWait + time.Duration(len(handled))*catchUpPace
	if p.handleWait != nil {
		wait = p.handleWait(len(handled))
	}
	deadline := time.NewTimer(wait)
	defer deadline.Stop()
	for _, ch := range handled {
		select {
		case <-ch:
		case <-ctx.Done():
			return ctx.Err()
		case <-deadline.C:
			return errors.New("the bridge did not handle the queued events in time")
		}
	}
	return nil
}

// request runs one request of the pass: after catchUpPace since the last
// one, and again after each 429, as often as it takes.
func (p *catchUpPass) request(ctx context.Context, do func() error) error {
	wait := catchUpRateWait
	for {
		if !p.lastReq.IsZero() {
			if err := p.clock.Sleep(ctx, catchUpPace-p.clock.Now().Sub(p.lastReq)); err != nil {
				return err
			}
		}
		p.lastReq = p.clock.Now()
		p.requests++
		err := do()
		if err == nil || responseStatusCode(err) != http.StatusTooManyRequests {
			return err
		}
		p.log.Warn().Dur("retry_in", wait).Msg("LinkedIn asks the catch-up to slow down")
		if err := p.clock.Sleep(ctx, wait); err != nil {
			return err
		}
		wait = min(wait*2, catchUpRateWaitMax)
	}
}

// seedCatchUpState gives a login with no watermark its first one. A login
// that the bridge never synced gets now: the first sync imports its past.
// A login that the bridge synced before this code gets catchUpFirstLookback.
func seedCatchUpState(state *catchUpState, syncedBefore bool, now time.Time) bool {
	if !state.Watermark.IsZero() || state.Pass != nil {
		return false
	}
	if syncedBefore {
		state.Watermark = jsontime.UM(now.Add(-catchUpFirstLookback))
	} else {
		state.Watermark = jsontime.UM(now)
	}
	return true
}
