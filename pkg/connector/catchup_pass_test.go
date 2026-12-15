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

// Soak and chaos tests of the catch-up pass, with a fake LinkedIn, a fake
// bridge, and a fake clock. The rule every test checks: after the catch-up
// ends, the database holds every message that LinkedIn delivered up to the
// watermark, each one exactly once.

import (
	"context"
	"encoding/json"
	"errors"
	"math/rand/v2"
	"slices"
	"sort"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/rs/zerolog"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.mau.fi/util/jsontime"
	"maunium.net/go/mautrix/bridgev2/networkid"

	"go.mau.fi/mautrix-linkedin/pkg/linkedingo"
)

var catchUpT0 = time.Date(2026, 1, 5, 9, 0, 0, 0, time.UTC)

// fakeClock moves only when a test or a Sleep moves it.
type fakeClock struct {
	mu    sync.Mutex
	now   time.Time
	slept time.Duration
}

func (c *fakeClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *fakeClock) Sleep(ctx context.Context, d time.Duration) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if d > 0 {
		c.mu.Lock()
		c.now = c.now.Add(d)
		c.slept += d
		c.mu.Unlock()
	}
	return nil
}

func (c *fakeClock) advance(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.now = c.now.Add(d)
}

func convURN(i int) linkedingo.URN {
	return linkedingo.NewURN("urn:li:msg_conversation:(urn:li:fsd_profile:ME,2-c" + strconv.Itoa(i) + ")")
}

// fakeLinkedIn holds conversations and their messages. A message is visible
// only once the clock passed its time.
type fakeLinkedIn struct {
	mu    sync.Mutex
	clock *fakeClock
	convs map[string][]linkedingo.Message // sorted, oldest first
	urns  map[string]linkedingo.URN
	next  int

	offline    bool
	every429   int
	calls      int
	msgCalls   map[string]int
	brokenConv string
	// forgetBefore hides older messages: LinkedIn no longer returns them.
	forgetBefore time.Time
	// crash runs before each call; it can cancel the pass.
	crash func(call int)
	// cats holds the categories of a conversation; the default is the
	// primary inbox.
	cats map[string][]string
	// refuse holds the lists that answer 400.
	refuse map[string]bool
	// reactors holds the reactors of each emoji of each message.
	reactorsOf map[networkid.MessageID]map[string][]networkid.UserID
	// noReactors makes the next reactor reads return nobody.
	noReactors int
	// partialReactors makes reactor reads leave out the last reactor.
	partialReactors bool
	listCalls       map[string]int
	reactorCalls    int
}

func newFakeLinkedIn(clock *fakeClock) *fakeLinkedIn {
	return &fakeLinkedIn{
		clock: clock, convs: map[string][]linkedingo.Message{}, urns: map[string]linkedingo.URN{}, msgCalls: map[string]int{},
		cats: map[string][]string{}, refuse: map[string]bool{}, listCalls: map[string]int{},
		reactorsOf: map[networkid.MessageID]map[string][]networkid.UserID{},
	}
}

// add puts a message in conversation c at the time, and returns it.
func (f *fakeLinkedIn) add(c int, at time.Time) linkedingo.Message {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.next++
	urn := convURN(c)
	f.urns[urn.String()] = urn
	msg := linkedingo.Message{
		EntityURN:               linkedingo.NewURN("urn:li:msg_message:(urn:li:fsd_profile:ME,2-m" + strconv.Itoa(f.next) + ")"),
		DeliveredAt:             jsontime.UM(at),
		MessageBodyRenderFormat: linkedingo.MessageBodyRenderFormatDefault,
	}
	list := append(f.convs[urn.String()], msg)
	sort.SliceStable(list, func(i, j int) bool { return list[i].DeliveredAt.Before(list[j].DeliveredAt.Time) })
	f.convs[urn.String()] = list
	return msg
}

// change finds a message and changes it, as an edit, an unsend, or a
// reaction on LinkedIn does.
func (f *fakeLinkedIn) change(id networkid.MessageID, fn func(*linkedingo.Message)) {
	f.mu.Lock()
	defer f.mu.Unlock()
	for _, list := range f.convs {
		for i := range list {
			if list[i].MessageID() == id {
				fn(&list[i])
				return
			}
		}
	}
	panic("no such message")
}

func (f *fakeLinkedIn) edit(id networkid.MessageID, text string) {
	f.change(id, func(m *linkedingo.Message) {
		m.MessageBodyRenderFormat = linkedingo.MessageBodyRenderFormatEdited
		m.Body.Text = text
	})
}

func (f *fakeLinkedIn) unsend(id networkid.MessageID) {
	f.change(id, func(m *linkedingo.Message) {
		m.MessageBodyRenderFormat = linkedingo.MessageBodyRenderFormatRecalled
		m.Body.Text = ""
	})
}

// setReactors sets the reactors of one emoji, and the summary that LinkedIn
// shows for them.
func (f *fakeLinkedIn) setReactors(id networkid.MessageID, emoji string, who ...networkid.UserID) {
	f.change(id, func(m *linkedingo.Message) {
		m.ReactionSummaries = slices.DeleteFunc(m.ReactionSummaries, func(s linkedingo.ReactionSummary) bool { return s.Emoji == emoji })
		if len(who) > 0 {
			m.ReactionSummaries = append(m.ReactionSummaries, linkedingo.ReactionSummary{
				Emoji: emoji, Count: len(who), ViewerReacted: slices.Contains(who, "ME"),
			})
		}
	})
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.reactorsOf[id] == nil {
		f.reactorsOf[id] = map[string][]networkid.UserID{}
	}
	f.reactorsOf[id][emoji] = slices.Clone(who)
}

func (f *fakeLinkedIn) call(ctx context.Context) error {
	f.mu.Lock()
	f.calls++
	n, crash := f.calls, f.crash
	f.mu.Unlock()
	if crash != nil {
		crash(n)
	}
	f.mu.Lock()
	offline, every := f.offline, f.every429
	f.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return err
	}
	if offline {
		return &linkedingo.LinkError{Code: linkedingo.LinkErrorDeviceOffline}
	}
	if every > 0 && n%every == 0 {
		return &linkedingo.ResponseError{StatusCode: 429}
	}
	return nil
}

// visible returns the messages of a conversation that LinkedIn shows now.
func (f *fakeLinkedIn) visible(id string, now time.Time) []linkedingo.Message {
	var out []linkedingo.Message
	for _, m := range f.convs[id] {
		if !m.DeliveredAt.After(now) && !m.DeliveredAt.Before(f.forgetBefore) {
			out = append(out, m)
		}
	}
	return out
}

// conversation returns a conversation as LinkedIn shows it now.
func (f *fakeLinkedIn) conversation(id string, now time.Time) (linkedingo.Conversation, bool) {
	vis := f.visible(id, now)
	if len(vis) == 0 {
		return linkedingo.Conversation{}, false
	}
	cats := f.cats[id]
	if cats == nil {
		cats = []string{"INBOX", "PRIMARY_INBOX"}
	}
	return linkedingo.Conversation{
		EntityURN:      f.urns[id],
		LastActivityAt: vis[len(vis)-1].DeliveredAt,
		Categories:     cats,
	}, true
}

func (f *fakeLinkedIn) conversations(ctx context.Context, category, cursor string) ([]linkedingo.Conversation, string, error) {
	if err := f.call(ctx); err != nil {
		return nil, "", err
	}
	now := f.clock.Now()
	f.mu.Lock()
	defer f.mu.Unlock()
	f.listCalls[category]++
	if f.refuse[category] {
		return nil, "", &linkedingo.ResponseError{StatusCode: 400}
	}
	var all []linkedingo.Conversation
	for id := range f.urns {
		conv, ok := f.conversation(id, now)
		if ok && slices.Contains(conv.Categories, category) {
			all = append(all, conv)
		}
	}
	sort.Slice(all, func(i, j int) bool {
		if !all[i].LastActivityAt.Equal(all[j].LastActivityAt.Time) {
			return all[i].LastActivityAt.After(all[j].LastActivityAt.Time)
		}
		return all[i].EntityURN.String() < all[j].EntityURN.String()
	})
	from := 0
	if cursor != "" {
		from, _ = strconv.Atoi(cursor)
	}
	to := min(from+20, len(all))
	next := ""
	if to < len(all) {
		next = strconv.Itoa(to)
	}
	return all[from:to], next, nil
}

func (f *fakeLinkedIn) messagesBefore(ctx context.Context, conv linkedingo.URN, before time.Time, count int) ([]linkedingo.Message, error) {
	if err := f.call(ctx); err != nil {
		return nil, err
	}
	now := f.clock.Now()
	f.mu.Lock()
	defer f.mu.Unlock()
	f.msgCalls[conv.String()]++
	if conv.String() == f.brokenConv {
		return nil, errors.New("a broken conversation")
	}
	var out []linkedingo.Message
	vis := f.visible(conv.String(), now)
	for i := len(vis) - 1; i >= 0 && len(out) < count; i-- {
		if vis[i].DeliveredAt.Before(before) {
			out = append(out, vis[i])
		}
	}
	return out, nil
}

func (f *fakeLinkedIn) reactors(ctx context.Context, msg linkedingo.URN, emoji string) ([]networkid.UserID, error) {
	if err := f.call(ctx); err != nil {
		return nil, err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	f.reactorCalls++
	if f.noReactors > 0 {
		f.noReactors--
		return nil, nil
	}
	who := slices.Clone(f.reactorsOf[linkedingo.Message{EntityURN: msg}.MessageID()][emoji])
	if f.partialReactors && len(who) > 1 {
		who = who[:len(who)-1]
	}
	return who, nil
}

// fakeBridge is the database of the bridge, its rooms, and its queue.
type fakeBridge struct {
	mu       sync.Mutex
	li       *fakeLinkedIn
	clock    *fakeClock
	rooms    map[string]bool
	db       map[networkid.MessageID]time.Time
	inserts  map[networkid.MessageID]int
	history  map[networkid.MessageID]bool
	saved    catchUpState
	saves    int
	acked    map[networkid.MessageID]bool
	backfill int // how many newest messages a new room imports by itself
	// loseQueued, when set, runs for each queued message. When it returns
	// true, the bridge crashes with the message still in its queue: the
	// message is lost, and the run ends.
	loseQueued func() bool
	lost       int
	// dead drops every save, like a process that was killed.
	dead bool
	// text holds the body that the room shows for each message.
	text map[networkid.MessageID]string
	// reactions holds the reactions in the room.
	reactions map[networkid.MessageID]map[string][]networkid.UserID
	edits     int
	removes   int
	reacts    int
	// queue tracks the events in flight, so a test can wait for an event
	// that a crashed run left behind before it reads the database.
	queue sync.WaitGroup
	// perRun, when set, is the most messages the bridge handles in one run.
	// The rest wait on release, and then are lost: a bridge slower than the
	// wait of the pass.
	perRun, handledThisRun int
	release                chan struct{}
}

func newFakeBridge(li *fakeLinkedIn, clock *fakeClock) *fakeBridge {
	return &fakeBridge{
		li: li, clock: clock,
		rooms:    map[string]bool{},
		db:       map[networkid.MessageID]time.Time{},
		inserts:  map[networkid.MessageID]int{},
		history:  map[networkid.MessageID]bool{},
		acked:    map[networkid.MessageID]bool{},
		backfill: 5,

		text:      map[networkid.MessageID]string{},
		reactions: map[networkid.MessageID]map[string][]networkid.UserID{},
	}
}

func (b *fakeBridge) store(msg linkedingo.Message) {
	b.inserts[msg.MessageID()]++
	b.db[msg.MessageID()] = msg.DeliveredAt.Time
	b.text[msg.MessageID()] = msg.Body.Text
	for _, s := range msg.ReactionSummaries {
		if b.reactions[msg.MessageID()] == nil {
			b.reactions[msg.MessageID()] = map[string][]networkid.UserID{}
		}
		b.reactions[msg.MessageID()][s.Emoji] = slices.Clone(b.li.reactorsOf[msg.MessageID()][s.Emoji])
	}
}

// syncUpTo puts every message up to the time in the database, as a bridge
// that was in sync then. Every conversation with a message has a room.
func (b *fakeBridge) syncUpTo(at time.Time) {
	b.li.mu.Lock()
	defer b.li.mu.Unlock()
	b.mu.Lock()
	defer b.mu.Unlock()
	for id, list := range b.li.convs {
		for _, m := range list {
			if !m.DeliveredAt.After(at) {
				b.rooms[id] = true
				b.store(m)
			}
		}
	}
}

func (b *fakeBridge) room(_ context.Context, conv linkedingo.Conversation) (networkid.PortalKey, bool, time.Time, error) {
	key := networkid.PortalKey{ID: networkid.PortalID(conv.EntityURN.String())}
	b.mu.Lock()
	defer b.mu.Unlock()
	if !b.rooms[conv.EntityURN.String()] {
		return key, false, time.Time{}, nil
	}
	var oldest time.Time
	b.li.mu.Lock()
	for _, m := range b.li.convs[conv.EntityURN.String()] {
		if _, ok := b.db[m.MessageID()]; ok && (oldest.IsZero() || m.DeliveredAt.Before(oldest)) {
			oldest = m.DeliveredAt.Time
		}
	}
	b.li.mu.Unlock()
	return key, true, oldest, nil
}

// open makes the room, and imports the newest messages like the backfill.
func (b *fakeBridge) open(_ context.Context, conv linkedingo.Conversation) (bool, error) {
	now := b.clock.Now()
	b.li.mu.Lock()
	vis := b.li.visible(conv.EntityURN.String(), now)
	b.li.mu.Unlock()
	b.mu.Lock()
	defer b.mu.Unlock()
	b.rooms[conv.EntityURN.String()] = true
	for i := max(0, len(vis)-b.backfill); i < len(vis); i++ {
		if _, ok := b.db[vis[i].MessageID()]; !ok {
			b.store(vis[i])
		}
	}
	return true, nil
}

func (b *fakeBridge) held(_ context.Context, _ networkid.PortalKey, msg linkedingo.Message) (heldMessage, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if _, ok := b.db[msg.MessageID()]; !ok {
		return heldMessage{}, nil
	}
	held := heldMessage{Known: true}
	held.Stale = msg.MessageBodyRenderFormat == linkedingo.MessageBodyRenderFormatEdited && b.text[msg.MessageID()] != msg.Body.Text
	for emoji, who := range b.reactions[msg.MessageID()] {
		if len(who) > 0 {
			if held.Reactions == nil {
				held.Reactions = map[string][]networkid.UserID{}
			}
			held.Reactions[emoji] = slices.Clone(who)
		}
	}
	return held, nil
}

// later runs fn in the background, like the bridge queue, unless the pass
// ended first.
func (b *fakeBridge) later(ctx context.Context, fn func()) <-chan struct{} {
	done := make(chan struct{})
	b.queue.Add(1)
	go func() {
		defer b.queue.Done()
		defer close(done)
		if ctx.Err() != nil {
			return
		}
		b.mu.Lock()
		defer b.mu.Unlock()
		fn()
	}()
	return done
}

func (b *fakeBridge) edit(ctx context.Context, _ networkid.PortalKey, msg linkedingo.Message) <-chan struct{} {
	return b.later(ctx, func() {
		b.edits++
		b.text[msg.MessageID()] = msg.Body.Text
	})
}

func (b *fakeBridge) remove(ctx context.Context, _ networkid.PortalKey, msg linkedingo.Message) <-chan struct{} {
	return b.later(ctx, func() {
		b.removes++
		delete(b.db, msg.MessageID())
		delete(b.reactions, msg.MessageID())
	})
}

func (b *fakeBridge) react(ctx context.Context, _ networkid.PortalKey, msg linkedingo.Message, emoji string, sender networkid.UserID, add bool) <-chan struct{} {
	return b.later(ctx, func() {
		b.reacts++
		if b.reactions[msg.MessageID()] == nil {
			b.reactions[msg.MessageID()] = map[string][]networkid.UserID{}
		}
		who := slices.DeleteFunc(b.reactions[msg.MessageID()][emoji], func(u networkid.UserID) bool { return u == sender })
		if add {
			who = append(who, sender)
		}
		b.reactions[msg.MessageID()][emoji] = who
	})
}

// deliver handles the message in the background, like the bridge queue. A
// message whose pass ended (a crash) before it was handled is lost.
func (b *fakeBridge) deliver(ctx context.Context, _ networkid.PortalKey, msg linkedingo.Message, history bool) <-chan struct{} {
	done := make(chan struct{})
	b.queue.Add(1)
	go func() {
		defer b.queue.Done()
		defer close(done)
		if ctx.Err() != nil {
			return
		}
		b.mu.Lock()
		if b.perRun > 0 && b.handledThisRun >= b.perRun {
			b.mu.Unlock()
			<-b.release
			return
		}
		b.handledThisRun++
		defer b.mu.Unlock()
		if b.loseQueued != nil && b.loseQueued() {
			b.lost++
			return
		}
		b.store(msg)
		b.history[msg.MessageID()] = history
	}()
	return done
}

func (b *fakeBridge) ackedByStream(msg linkedingo.Message) bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.acked[msg.MessageID()]
}

func (b *fakeBridge) missedByStream(time.Time, time.Time) bool { return false }

func (b *fakeBridge) saveState(ctx context.Context, state catchUpState) error {
	if err := ctx.Err(); err != nil {
		return err // like userLogin.Save on a context that ended
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.dead {
		return nil
	}
	b.saved = state.clone()
	b.saves++
	return nil
}

// restart reads the saved state, like a bridge that starts again.
func (b *fakeBridge) restart() catchUpState {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.saved.clone()
}

func newPass(li *fakeLinkedIn, b *fakeBridge, clock *fakeClock) *catchUpPass {
	truncated := false
	return &catchUpPass{platform: li, bridge: b, clock: clock, log: zerolog.Nop(), failures: map[string]int{}, truncated: &truncated, self: "ME"}
}

// catchUpUntilDone runs passes like the loop does, until one completes. Each
// failed run is a new pass from the saved state, as after a restart.
func catchUpUntilDone(t *testing.T, li *fakeLinkedIn, b *fakeBridge, clock *fakeClock, maxRuns int, between func(run int)) catchUpState {
	t.Helper()
	pass := newPass(li, b, clock)
	for run := 0; run < maxRuns; run++ {
		if between != nil {
			between(run)
		}
		state := b.restart()
		ctx, cancel := context.WithCancel(context.Background())
		res, err := pass.run(ctx, &state, nil)
		cancel()
		if err == nil {
			require.True(t, res.Complete)
			b.queue.Wait()
			return b.restart()
		}
		clock.advance(catchUpRetry)
	}
	t.Fatalf("the catch-up did not finish in %d runs", maxRuns)
	return catchUpState{}
}

// assertExactlyOnce checks the rule: every message up to the watermark is
// in the database, and none went in twice.
func assertExactlyOnce(t *testing.T, li *fakeLinkedIn, b *fakeBridge, watermark time.Time) int {
	t.Helper()
	li.mu.Lock()
	defer li.mu.Unlock()
	b.mu.Lock()
	defer b.mu.Unlock()
	checked := 0
	for id, list := range li.convs {
		for _, m := range list {
			if m.DeliveredAt.After(watermark) {
				continue
			}
			checked++
			_, ok := b.db[m.MessageID()]
			require.True(t, ok, "missing %s of %s at %s", m.EntityURN, id, m.DeliveredAt.Time)
		}
	}
	for id, n := range b.inserts {
		require.Equal(t, 1, n, "%s went in %d times", id, n)
	}
	return checked
}

// yearOffline builds the scenario of a computer that stayed offline for a
// year: 150 conversations in sync at catchUpT0, then a year of messages,
// some conversations with deep history, some new ones, and the reply
// behind our own newer message (2026-12-15).
func yearOffline(t *testing.T) (*fakeLinkedIn, *fakeBridge, *fakeClock, linkedingo.Message) {
	t.Helper()
	clock := &fakeClock{now: catchUpT0}
	li := newFakeLinkedIn(clock)
	rng := rand.New(rand.NewPCG(7, 11))
	const old = 150
	for c := 0; c < old; c++ {
		for k := 0; k < 1+rng.IntN(8); k++ {
			li.add(c, catchUpT0.Add(-time.Duration(1+rng.IntN(400*24))*time.Hour))
		}
	}
	b := newFakeBridge(li, clock)
	b.syncUpTo(catchUpT0)
	b.saved = catchUpState{Watermark: jsontime.UM(catchUpT0)}

	year := 365 * 24 * time.Hour
	// Light traffic in 60 old conversations.
	for c := 0; c < 60; c++ {
		for k := 0; k < 1+rng.IntN(15); k++ {
			li.add(c, catchUpT0.Add(time.Duration(rng.Int64N(int64(year)))))
		}
	}
	// Deep history: three conversations with hundreds of messages.
	for _, c := range []int{100, 101, 102} {
		for k := 0; k < 350+rng.IntN(300); k++ {
			li.add(c, catchUpT0.Add(time.Duration(rng.Int64N(int64(year)))))
		}
	}
	// New conversations, one of them deep.
	for c := 1000; c < 1025; c++ {
		n := 1 + rng.IntN(10)
		if c == 1000 {
			n = 240
		}
		for k := 0; k < n; k++ {
			li.add(c, catchUpT0.Add(time.Duration(rng.Int64N(int64(year)))))
		}
	}
	// The 2026-12-15 case: a reply that the stream missed, behind our own
	// newer message that the bridge holds.
	reply := li.add(140, catchUpT0.Add(300*24*time.Hour))
	own := li.add(140, catchUpT0.Add(301*24*time.Hour))
	b.mu.Lock()
	b.store(own)
	b.mu.Unlock()

	clock.advance(year)
	return li, b, clock, reply
}

func TestCatchUpAfterAYearOfflineBringsEveryMessageExactlyOnce(t *testing.T) {
	li, b, clock, reply := yearOffline(t)
	li.every429 = 37
	start := clock.Now()
	state := catchUpUntilDone(t, li, b, clock, 3, nil)

	assert.Equal(t, start.Add(-streamGrace), state.Watermark.Time, "the watermark moves to the pass start, less the grace")
	assert.Nil(t, state.Pass)
	n := assertExactlyOnce(t, li, b, state.Watermark.Time)
	assert.Greater(t, n, 2000)
	assert.Contains(t, b.db, reply.MessageID(), "the reply behind our own newer message came back")
	assert.True(t, b.history[reply.MessageID()], "a repaired message from long ago is history")

	// A conversation with no activity since the watermark costs no read.
	for c := 103; c < 140; c++ {
		assert.Zero(t, li.msgCalls[convURN(c).String()], "conversation %d had no activity", c)
	}
	// The deep conversations took many pages, and the pass waited out every 429.
	assert.Greater(t, li.msgCalls[convURN(100).String()], 15)
	t.Logf("%d messages checked, %d calls, %s of waits on the fake clock", n, li.calls, clock.slept)
}

func TestCatchUpSurvivesACrashEveryFewRequests(t *testing.T) {
	li, b, clock, reply := yearOffline(t)
	// Each run dies after 40 more requests, or at every 9th queued message,
	// which is then lost from the bridge queue. A dead process saves
	// nothing after the crash.
	calls := 0
	queued := 0
	var cancelRun context.CancelFunc
	runs := 0
	for ; runs < 500; runs++ {
		state := b.restart()
		ctx, cancel := context.WithCancel(context.Background())
		cancelRun = cancel
		limit := calls + 40
		kill := func() {
			b.mu.Lock()
			b.dead = true
			b.mu.Unlock()
			cancelRun()
		}
		li.mu.Lock()
		li.crash = func(n int) {
			if n >= limit {
				kill()
			}
		}
		li.mu.Unlock()
		b.mu.Lock()
		b.dead = false
		b.loseQueued = func() bool {
			queued++
			if queued%9 == 0 {
				b.dead = true
				cancelRun()
				return true
			}
			return false
		}
		b.mu.Unlock()
		// A restart forgets the in-memory counts, like a new process.
		pass := newPass(li, b, clock)
		res, err := pass.run(ctx, &state, nil)
		cancel()
		li.mu.Lock()
		calls = li.calls
		li.mu.Unlock()
		if err == nil {
			require.True(t, res.Complete)
			break
		}
		require.ErrorIs(t, err, context.Canceled)
		clock.advance(time.Minute)
	}
	require.Less(t, runs, 500, "the catch-up never finished")
	b.queue.Wait()
	require.Greater(t, b.lost, 10, "the test lost queued messages")
	state := b.restart()
	assert.Nil(t, state.Pass)
	assertExactlyOnce(t, li, b, state.Watermark.Time)
	assert.Contains(t, b.db, reply.MessageID())
	t.Logf("finished after %d crashes, with %d queued messages lost", runs, b.lost)
}

func TestCatchUpWithAFlappingComputer(t *testing.T) {
	li, b, clock, _ := yearOffline(t)
	// The computer drops every 25 requests, and comes back for the next run.
	li.crash = func(n int) {
		li.mu.Lock()
		li.offline = n%25 == 0
		li.mu.Unlock()
	}
	state := catchUpUntilDone(t, li, b, clock, 1000, func(int) {
		li.mu.Lock()
		li.offline = false
		li.mu.Unlock()
	})
	assertExactlyOnce(t, li, b, state.Watermark.Time)
}

func TestCatchUpThroughABridgeRestartWhileTheComputerIsOffline(t *testing.T) {
	li, b, clock, _ := yearOffline(t)
	li.offline = true
	// The bridge starts, and the computer is offline: the pass saves itself
	// and stops at once.
	state := b.restart()
	pass := newPass(li, b, clock)
	_, err := pass.run(context.Background(), &state, nil)
	require.True(t, isNotSentLinkError(err))
	saved := b.restart()
	require.NotNil(t, saved.Pass, "the pass in progress is saved")
	firstStart := saved.Pass.Start

	// The bridge restarts twice, a week apart, and the computer is still
	// offline. The pass keeps its start: no time is lost or skipped.
	for range 2 {
		clock.advance(7 * 24 * time.Hour)
		state = b.restart()
		_, err = newPass(li, b, clock).run(context.Background(), &state, nil)
		require.True(t, isNotSentLinkError(err))
		assert.Equal(t, firstStart, b.restart().Pass.Start)
	}

	// Messages keep coming while the computer is away.
	for k := range 30 {
		li.add(7, clock.Now().Add(-time.Duration(k)*time.Hour))
	}
	// The computer comes online: the old pass ends at its start, and one
	// more pass covers the time after it.
	li.offline = false
	state = catchUpUntilDone(t, li, b, clock, 3, nil)
	assert.Equal(t, firstStart.Add(-streamGrace), state.Watermark.Time)
	state = catchUpUntilDone(t, li, b, clock, 3, nil)
	assertExactlyOnce(t, li, b, state.Watermark.Time)
}

func TestCatchUpAfterSleepAndWake(t *testing.T) {
	clock := &fakeClock{now: catchUpT0}
	li := newFakeLinkedIn(clock)
	for c := range 5 {
		li.add(c, catchUpT0.Add(-time.Hour))
	}
	b := newFakeBridge(li, clock)
	b.syncUpTo(catchUpT0)
	b.saved = catchUpState{Watermark: jsontime.UM(catchUpT0)}

	// The computer sleeps 9 hours. Messages come in all night.
	var night []linkedingo.Message
	for h := range 9 {
		night = append(night, li.add(h%5, catchUpT0.Add(time.Duration(h)*time.Hour+time.Minute)))
	}
	clock.advance(9 * time.Hour)
	state := catchUpUntilDone(t, li, b, clock, 3, nil)
	assertExactlyOnce(t, li, b, state.Watermark.Time)
	for _, m := range night {
		age := clock.Now().Sub(m.DeliveredAt.Time)
		assert.Equal(t, age > liveRepairMaxAge, b.history[m.MessageID()], "history only past 6 h (age %s)", age)
	}
}

func TestCatchUpLeavesAYoungMessageToTheStreamAndTheNextPass(t *testing.T) {
	clock := &fakeClock{now: catchUpT0}
	li := newFakeLinkedIn(clock)
	li.add(1, catchUpT0.Add(-time.Hour))
	b := newFakeBridge(li, clock)
	b.syncUpTo(catchUpT0)
	b.saved = catchUpState{Watermark: jsontime.UM(catchUpT0)}

	clock.advance(10 * time.Minute)
	young := li.add(1, clock.Now().Add(-30*time.Second))
	catchUpUntilDone(t, li, b, clock, 3, nil)
	assert.NotContains(t, b.db, young.MessageID(), "the stream owns a message younger than the grace")

	clock.advance(5 * time.Minute)
	state := catchUpUntilDone(t, li, b, clock, 3, nil)
	assert.Contains(t, b.db, young.MessageID(), "the next pass reads back past the old watermark")
	assertExactlyOnce(t, li, b, state.Watermark.Time)
}

// The stream acked a message, but the database does not hold it: its
// handling is slow or failed. The pass queues it, and it lands once.
func TestCatchUpQueuesAMessageTheStreamAckedButDidNotStore(t *testing.T) {
	clock := &fakeClock{now: catchUpT0}
	li := newFakeLinkedIn(clock)
	li.add(1, catchUpT0.Add(-time.Hour))
	b := newFakeBridge(li, clock)
	b.syncUpTo(catchUpT0)
	b.saved = catchUpState{Watermark: jsontime.UM(catchUpT0)}
	clock.advance(time.Hour)
	m := li.add(1, catchUpT0.Add(10*time.Minute))
	b.acked[m.MessageID()] = true
	pass := newPass(li, b, clock)
	state := b.restart()
	_, err := pass.run(context.Background(), &state, nil)
	require.NoError(t, err)
	b.queue.Wait()
	assert.Equal(t, 1, b.inserts[m.MessageID()])
}

// A bridge slower than the wait of the pass: each run stores 10 of the 50
// new messages of one conversation. Progress is no failure, so the
// conversation never reaches the give-up rule, and every message lands.
func TestCatchUpNeverGivesUpOnAConversationThatMovesForward(t *testing.T) {
	clock := &fakeClock{now: catchUpT0}
	li := newFakeLinkedIn(clock)
	li.add(0, catchUpT0.Add(-time.Hour))
	b := newFakeBridge(li, clock)
	b.syncUpTo(catchUpT0)
	b.saved = catchUpState{Watermark: jsontime.UM(catchUpT0)}
	clock.advance(2 * time.Hour)
	var msgs []linkedingo.Message
	for k := range 50 {
		msgs = append(msgs, li.add(0, catchUpT0.Add(time.Duration(k+1)*time.Minute)))
	}
	b.perRun = 10
	b.release = make(chan struct{})
	defer func() {
		close(b.release)
		b.queue.Wait()
	}()

	pass := newPass(li, b, clock)
	pass.handleWait = func(int) time.Duration { return 50 * time.Millisecond }
	var res catchUpResult
	var err error
	runs := 0
	for ; runs < 10; runs++ {
		b.mu.Lock()
		b.handledThisRun = 0
		b.mu.Unlock()
		state := b.restart()
		res, err = pass.run(context.Background(), &state, nil)
		if err == nil {
			break
		}
		require.ErrorIs(t, err, errCatchUpIncomplete)
	}
	require.NoError(t, err)
	assert.Equal(t, 4, runs, "four runs of 10, then the last 10 in a run that ends")
	assert.Zero(t, res.Skipped)
	b.mu.Lock()
	defer b.mu.Unlock()
	for _, m := range msgs {
		assert.Equal(t, 1, b.inserts[m.MessageID()], "message %s", m.EntityURN)
	}
}

func TestCatchUpGoesOnWithoutAConversationThatAlwaysFails(t *testing.T) {
	clock := &fakeClock{now: catchUpT0}
	li := newFakeLinkedIn(clock)
	b := newFakeBridge(li, clock)
	b.saved = catchUpState{Watermark: jsontime.UM(catchUpT0)}
	for c := range 3 {
		li.add(c, catchUpT0.Add(-time.Hour))
	}
	b.syncUpTo(catchUpT0)
	clock.advance(time.Hour)
	for c := range 3 {
		li.add(c, catchUpT0.Add(10*time.Minute))
	}
	li.brokenConv = convURN(1).String()

	pass := newPass(li, b, clock)
	for run := 1; run < catchUpGiveUp; run++ {
		state := b.restart()
		_, err := pass.run(context.Background(), &state, nil)
		require.ErrorIs(t, err, errCatchUpIncomplete)
		assert.Equal(t, catchUpT0, b.restart().Watermark.Time, "the watermark waits")
	}
	state := b.restart()
	res, err := pass.run(context.Background(), &state, nil)
	require.NoError(t, err)
	assert.Equal(t, 1, res.Skipped)
	assert.True(t, state.Watermark.After(catchUpT0))
}

func TestCatchUpLogsOnceThatLinkedInForgotOldHistory(t *testing.T) {
	clock := &fakeClock{now: catchUpT0}
	li := newFakeLinkedIn(clock)
	b := newFakeBridge(li, clock)
	for c := range 2 {
		li.add(c, catchUpT0.Add(-2*time.Hour))
	}
	b.syncUpTo(catchUpT0)
	b.saved = catchUpState{Watermark: jsontime.UM(catchUpT0.Add(-3 * time.Hour))}
	for c := range 2 {
		li.add(c, catchUpT0.Add(-time.Hour))
	}
	li.forgetBefore = catchUpT0.Add(-90 * time.Minute)
	clock.advance(time.Hour)
	pass := newPass(li, b, clock)
	state := b.restart()
	_, err := pass.run(context.Background(), &state, nil)
	require.NoError(t, err)
	assert.True(t, *pass.truncated)
}

func TestSeedCatchUpState(t *testing.T) {
	now := catchUpT0
	var s catchUpState
	assert.True(t, seedCatchUpState(&s, false, now))
	assert.Equal(t, now, s.Watermark.Time, "a new login: the first sync owns the past")

	s = catchUpState{}
	assert.True(t, seedCatchUpState(&s, true, now))
	assert.Equal(t, now.Add(-catchUpFirstLookback), s.Watermark.Time, "a login from before the watermark")

	assert.False(t, seedCatchUpState(&s, true, now.Add(time.Hour)), "a watermark stays")
	s = catchUpState{Pass: &catchUpPassState{Start: jsontime.UM(now)}}
	assert.False(t, seedCatchUpState(&s, true, now), "a pass in progress stays")
}

func TestCatchUpStateClonesThePass(t *testing.T) {
	s := catchUpState{Pass: &catchUpPassState{Done: []string{"a"}}}
	c := s.clone()
	c.Pass.Done = append(c.Pass.Done, "b")
	c.Pass.Done[0] = "z"
	assert.Equal(t, []string{"a"}, s.Pass.Done)
}

func TestOnlineEdgeKicksTheLoop(t *testing.T) {
	rec := &runRecorder{t: t}
	var loop catchUpLoop
	loop.start(context.Background(), time.Hour, time.Hour, rec.run)
	defer loop.stop()
	require.Eventually(t, func() bool { return len(rec.got()) == 1 }, time.Second, time.Millisecond)

	edges := make(chan linkedingo.LinkPresence, 1)
	var w onlineWatch
	w.start(context.Background(), func(ctx context.Context) <-chan linkedingo.LinkPresence {
		out := make(chan linkedingo.LinkPresence)
		go func() {
			defer close(out)
			for {
				select {
				case <-ctx.Done():
					return
				case p := <-edges:
					out <- p
				}
			}
		}()
		return out
	}, func(linkedingo.LinkPresence) { loop.kickNow(catchUpReasonOnline) })
	edges <- linkedingo.LinkPresence{Online: true, Device: "dev", Epoch: 4}
	require.Eventually(t, func() bool { return slices.Contains(rec.got(), catchUpReasonOnline) }, time.Second, time.Millisecond)
	w.stop()
	assert.Nil(t, w.cancel)
}

// Many short tests in one: the loop never runs two passes at once, even
// when edges, reconnects, and the timer all come together.
func TestCatchUpLoopUnderEveryTriggerAtOnce(t *testing.T) {
	rec := &runRecorder{t: t}
	var loop catchUpLoop
	loop.start(context.Background(), 2*time.Millisecond, time.Millisecond, rec.run)
	var wg sync.WaitGroup
	for i := range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range 200 {
				loop.kickNow([]string{catchUpReasonOnline, catchUpReasonReconnect}[i%2])
			}
		}()
	}
	wg.Wait()
	loop.stop()
	assert.NotEmpty(t, rec.got())
}

// A conversation in each folder: the primary inbox, Other, a message
// request, the archive, a folder that only the delta shows, and spam.
func TestCatchUpReadsEveryFolder(t *testing.T) {
	clock := &fakeClock{now: catchUpT0}
	li := newFakeLinkedIn(clock)
	b := newFakeBridge(li, clock)
	b.saved = catchUpState{Watermark: jsontime.UM(catchUpT0)}
	b.backfill = 0
	folders := map[int][]string{
		0: {"INBOX", "PRIMARY_INBOX"},
		1: {"INBOX", "SECONDARY_INBOX"},
		2: {"INBOX"}, // a message request
		3: {"ARCHIVE"},
		4: {"SOMETHING_NEW"},
		5: {"SPAM"},
	}
	clock.advance(time.Hour)
	var want []linkedingo.Message
	for c, cats := range folders {
		li.cats[convURN(c).String()] = cats
		for k := range 3 {
			m := li.add(c, catchUpT0.Add(time.Duration(10+k)*time.Minute))
			if c != 5 {
				want = append(want, m)
			}
		}
	}
	li.mu.Lock()
	delta, _ := li.conversation(convURN(4).String(), clock.Now())
	li.mu.Unlock()

	pass := newPass(li, b, clock)
	state := b.restart()
	res, err := pass.run(context.Background(), &state, []linkedingo.Conversation{delta})
	require.NoError(t, err)
	require.True(t, res.Complete)
	for _, m := range want {
		assert.Equal(t, 1, b.inserts[m.MessageID()], "message %s", m.EntityURN)
	}
	assert.Zero(t, li.msgCalls[convURN(5).String()], "spam is never read")
	assert.Equal(t, 5, res.Conversations, "a conversation in two lists is read once")
	for _, c := range catchUpCategories {
		assert.Equal(t, 1, li.listCalls[c], "list %s", c)
	}
}

func TestCatchUpSkipsAListThatLinkedInRefuses(t *testing.T) {
	clock := &fakeClock{now: catchUpT0}
	li := newFakeLinkedIn(clock)
	b := newFakeBridge(li, clock)
	b.saved = catchUpState{Watermark: jsontime.UM(catchUpT0)}
	clock.advance(time.Hour)
	m := li.add(0, catchUpT0.Add(10*time.Minute))
	li.refuse["SECONDARY_INBOX"] = true

	pass := newPass(li, b, clock)
	for range 2 {
		state := b.restart()
		_, err := pass.run(context.Background(), &state, nil)
		require.NoError(t, err)
		clock.advance(catchUpEvery)
	}
	assert.Contains(t, b.db, m.MessageID())
	assert.Equal(t, 1, li.listCalls["SECONDARY_INBOX"], "a refused list is asked for once")

	// The primary inbox must answer.
	li.refuse[catchUpMainCategory] = true
	state := b.restart()
	_, err := newPass(li, b, clock).run(context.Background(), &state, nil)
	require.Error(t, err)
	assert.NotNil(t, b.restart().Pass, "the pass waits for the next run")
}

// While the computer was offline, a message was edited, one was unsent, one
// got reactions, and one lost its reaction.
func TestCatchUpRepairsEditsUnsendsAndReactions(t *testing.T) {
	clock := &fakeClock{now: catchUpT0}
	li := newFakeLinkedIn(clock)
	b := newFakeBridge(li, clock)
	var m []linkedingo.Message
	for k := range 4 {
		m = append(m, li.add(0, catchUpT0.Add(-time.Duration(4-k)*time.Minute)))
	}
	li.setReactors(m[3].MessageID(), "👍", "B")
	b.syncUpTo(catchUpT0)
	b.saved = catchUpState{Watermark: jsontime.UM(catchUpT0)}
	require.Equal(t, []networkid.UserID{"B"}, b.reactions[m[3].MessageID()]["👍"])

	clock.advance(time.Hour)
	li.edit(m[0].MessageID(), "the new text")
	li.unsend(m[1].MessageID())
	li.setReactors(m[2].MessageID(), "❤️", "A", "ME")
	li.setReactors(m[3].MessageID(), "👍")
	li.add(0, catchUpT0.Add(10*time.Minute)) // activity after the watermark

	pass := newPass(li, b, clock)
	state := b.restart()
	res, err := pass.run(context.Background(), &state, nil)
	require.NoError(t, err)
	assert.Equal(t, "the new text", b.text[m[0].MessageID()])
	assert.NotContains(t, b.db, m[1].MessageID(), "the unsent message is gone")
	assert.ElementsMatch(t, []networkid.UserID{"A", "ME"}, b.reactions[m[2].MessageID()]["❤️"])
	assert.Empty(t, b.reactions[m[3].MessageID()]["👍"])
	assert.Equal(t, 1, res.Edited)
	assert.Equal(t, 1, res.Removed)
	assert.Equal(t, 3, res.Reactions)
	assert.Equal(t, 1, li.reactorCalls, "the reactors are read only for an emoji that changed and still has reactors")

	// A second pass finds nothing to change.
	clock.advance(catchUpEvery)
	li.add(0, clock.Now().Add(-time.Minute))
	reads := li.msgCalls[convURN(0).String()]
	state = b.restart()
	res, err = pass.run(context.Background(), &state, nil)
	require.NoError(t, err)
	assert.Greater(t, li.msgCalls[convURN(0).String()], reads, "the second pass read the conversation")
	assert.Zero(t, res.Edited+res.Removed+res.Reactions)
	assert.Equal(t, 1, b.edits)
	assert.Equal(t, 1, b.removes)
}

func TestCatchUpRemovesNoReactionThatLinkedInMayStillCount(t *testing.T) {
	clock := &fakeClock{now: catchUpT0}
	li := newFakeLinkedIn(clock)
	b := newFakeBridge(li, clock)
	target := li.add(0, catchUpT0.Add(-time.Minute))
	li.setReactors(target.MessageID(), "👍", "A")
	b.syncUpTo(catchUpT0)
	b.saved = catchUpState{Watermark: jsontime.UM(catchUpT0)}

	clock.advance(time.Hour)
	li.setReactors(target.MessageID(), "👍", "B", "C", "D")
	li.add(0, catchUpT0.Add(10*time.Minute))

	// LinkedIn names nobody: the conversation waits for the next pass.
	li.noReactors = 1
	pass := newPass(li, b, clock)
	state := b.restart()
	_, err := pass.run(context.Background(), &state, nil)
	require.ErrorIs(t, err, errCatchUpIncomplete)
	assert.Equal(t, []networkid.UserID{"A"}, b.reactions[target.MessageID()]["👍"], "nothing changed on an empty answer")

	// LinkedIn names fewer than it counts: the pass only adds.
	li.partialReactors = true
	state = b.restart()
	_, err = pass.run(context.Background(), &state, nil)
	require.NoError(t, err)
	assert.ElementsMatch(t, []networkid.UserID{"A", "B", "C"}, b.reactions[target.MessageID()]["👍"])
}

// The box keeps the JSON of the state as it was, and a save of the login
// on another goroutine reads it under the lock of the box.
func TestCatchUpBoxKeepsTheJSONAndTheLock(t *testing.T) {
	meta := &UserLoginMetadata{CatchUp: &catchUpBox{}}
	state := catchUpState{
		Watermark: jsontime.UM(catchUpT0),
		Pass:      &catchUpPassState{Start: jsontime.UM(catchUpT0.Add(time.Hour)), From: jsontime.UM(catchUpT0), Done: []string{"a"}},
	}
	meta.CatchUp.store(state)
	data, err := json.Marshal(meta)
	require.NoError(t, err)
	assert.Contains(t, string(data), `"commsync_catch_up":{"watermark":`)
	var back UserLoginMetadata
	require.NoError(t, json.Unmarshal(data, &back))
	require.NotNil(t, back.CatchUp)
	got := back.CatchUp.load()
	assert.True(t, got.Watermark.Equal(state.Watermark.Time))
	require.NotNil(t, got.Pass)
	assert.True(t, got.Pass.Start.Equal(state.Pass.Start.Time))
	assert.True(t, got.Pass.From.Equal(state.Pass.From.Time))
	assert.Equal(t, state.Pass.Done, got.Pass.Done)

	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		for range 200 {
			_, _ = json.Marshal(meta)
		}
	}()
	go func() {
		defer wg.Done()
		for i := range 200 {
			s := state.clone()
			s.Pass.Done = append(s.Pass.Done, strconv.Itoa(i))
			meta.CatchUp.store(s)
		}
	}()
	wg.Wait()
}
