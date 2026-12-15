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
// message that LinkedIn delivered at or before it is in the database. It
// lives in the login metadata (catchUpState), so a restart, a crash, or a
// computer that stays offline for a year changes nothing.
//
// One pass:
//
//  1. Reads the primary inbox newest activity first, page by page, until a
//     page holds no conversation with activity after the watermark.
//  2. For each such conversation, reads its messages newest first, page by
//     page, until a page reaches back past the watermark or the conversation
//     starts. It stops on time, never on the first known message: a reply
//     that the stream missed can sit behind a newer message of our own.
//  3. Queues each message that the database does not hold, oldest first,
//     waits until the bridge handled it, and checks that the database holds
//     it now.
//  4. Moves the watermark to the start of the pass (less streamGrace) only
//     after every conversation succeeded.
//
// A crash, an offline computer, or a stop in the middle keeps the pass in
// the metadata: its start, its watermark, and the conversations it
// finished. The pass saves itself after each conversation, so a process
// that dies keeps all but the conversation it was on. The next run resumes
// it. A message that was queued but not yet
// handled at the crash is not in the database, so the resumed pass queues
// it again. A message that the database holds is never queued twice.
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
	// messages that a pass queued for one conversation.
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
)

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
	// conversations returns one page of the primary inbox, newest activity
	// first, and the cursor of the next page ("" at the end).
	conversations(ctx context.Context, cursor string) ([]linkedingo.Conversation, string, error)
	// messagesBefore returns up to count messages of a conversation that
	// LinkedIn delivered before the time, newest first or in any order.
	messagesBefore(ctx context.Context, conv linkedingo.URN, before time.Time, count int) ([]linkedingo.Message, error)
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
	// known is true when the database holds the message.
	known(ctx context.Context, key networkid.PortalKey, msg linkedingo.Message) (bool, error)
	// deliver queues a message. The channel closes when the bridge handled it.
	deliver(ctx context.Context, key networkid.PortalKey, msg linkedingo.Message, history bool) <-chan struct{}
	// ackedByStream is true for a message that the stream delivered a moment
	// ago, while the room still works on it.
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
	Skipped       int
	// Complete is true when the pass ended and moved the watermark.
	Complete bool
}

// errMessageNotStored ends the work on one conversation: the bridge handled
// a queued message, but the database does not hold it.
var errMessageNotStored = errors.New("the bridge handled a message but did not store it")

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

	requests int
	lastReq  time.Time
}

// run runs the pass in state.Pass, or starts one. It changes state and
// saves it at each checkpoint. An error leaves the pass in state, so the
// next run resumes it.
func (p *catchUpPass) run(ctx context.Context, state *catchUpState) (catchUpResult, error) {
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
	var cursor string
	seenCursors := map[string]bool{}
	for {
		var page []linkedingo.Conversation
		var next string
		err := p.request(ctx, func() (err error) {
			page, next, err = p.platform.conversations(ctx, cursor)
			return err
		})
		if err != nil {
			_ = checkpoint()
			return res, err
		}
		recent := false
		for _, conv := range page {
			if conv.LastActivityAt.IsZero() || !conv.LastActivityAt.After(readFrom) {
				continue
			}
			recent = true
			id := conv.EntityURN.String()
			if conv.EntityURN.IsEmpty() || done[id] || slices.Contains(conv.Categories, "SPAM") {
				continue
			}
			res.Conversations++
			delivered, missed, err := p.conversation(ctx, conv, readFrom, newest)
			res.Delivered += delivered
			res.Missed += missed
			if err != nil {
				if ctx.Err() != nil || isNotSentLinkError(err) {
					_ = checkpoint()
					return res, err
				}
				p.failures[id]++
				if p.failures[id] < catchUpGiveUp {
					complete = false
					log.Err(err).Str("conversation_urn", id).Int("failures", p.failures[id]).
						Msg("Failed to catch up a conversation; the next pass tries it again")
					continue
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
		}
		if !recent || len(page) == 0 || next == "" {
			break
		}
		if seenCursors[next] {
			// LinkedIn gave a cursor twice. The pass cannot prove that it saw
			// every conversation, so it does not move the watermark.
			log.Warn().Msg("The conversation list stopped advancing")
			complete = false
			break
		}
		seenCursors[next] = true
		cursor = next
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
		Int("skipped", res.Skipped).
		Time("new_watermark", state.Watermark.Time).
		Msg("Catch-up pass done")
	return res, nil
}

// errCatchUpIncomplete ends a run whose pass did not finish every
// conversation. The loop tries again soon, and the pass resumes.
var errCatchUpIncomplete = errors.New("the catch-up pass did not finish every conversation")

// conversation catches up one conversation: every message delivered after
// readFrom and at or before newest that the database does not hold.
func (p *catchUpPass) conversation(ctx context.Context, conv linkedingo.Conversation, readFrom, newest time.Time) (delivered, missed int, err error) {
	key, ok, oldest, err := p.bridge.room(ctx, conv)
	if err != nil {
		return 0, 0, err
	}
	if !ok {
		opened, err := p.bridge.open(ctx, conv)
		if err != nil || !opened {
			return 0, 0, err
		}
		if key, ok, oldest, err = p.bridge.room(ctx, conv); err != nil || !ok {
			return 0, 0, err
		}
	}

	seen := map[networkid.MessageID]bool{}
	var gap []linkedingo.Message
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
			return 0, 0, err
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
			if !wantedInCatchUp(msg, readFrom, newest) {
				continue
			}
			held, err := p.bridge.known(ctx, key, msg)
			if err != nil {
				return 0, 0, err
			}
			if !held && !p.bridge.ackedByStream(msg) {
				gap = append(gap, msg)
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
	if len(gap) == 0 {
		return 0, 0, nil
	}

	sort.SliceStable(gap, func(i, j int) bool { return gap[i].DeliveredAt.Before(gap[j].DeliveredAt.Time) })
	now := p.clock.Now()
	handled := make([]<-chan struct{}, 0, len(gap))
	for _, msg := range gap {
		if p.bridge.missedByStream(msg.DeliveredAt.Time, now) {
			missed++
		}
		handled = append(handled, p.bridge.deliver(ctx, key, msg, isHistoryRepair(msg.DeliveredAt.Time, now)))
	}
	if err := p.waitHandled(ctx, handled); err != nil {
		return 0, 0, err
	}
	for _, msg := range gap {
		held, err := p.bridge.known(ctx, key, msg)
		if err != nil {
			return 0, 0, err
		}
		if !held {
			return 0, 0, fmt.Errorf("%w: %s", errMessageNotStored, msg.EntityURN)
		}
	}
	return len(gap), missed, nil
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

// waitHandled waits until the bridge handled every queued message.
func (p *catchUpPass) waitHandled(ctx context.Context, handled []<-chan struct{}) error {
	deadline := time.NewTimer(catchUpHandleWait)
	defer deadline.Stop()
	for _, ch := range handled {
		select {
		case <-ch:
		case <-ctx.Done():
			return ctx.Err()
		case <-deadline.C:
			return errors.New("the bridge did not handle the queued messages in time")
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
