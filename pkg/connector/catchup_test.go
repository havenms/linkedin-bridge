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
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.mau.fi/util/jsontime"
	"maunium.net/go/mautrix/bridgev2"
	"maunium.net/go/mautrix/bridgev2/networkid"

	"go.mau.fi/mautrix-linkedin/pkg/linkedingo"
)

// runRecorder records the runs of a catch-up loop and fails the test when
// two runs overlap.
type runRecorder struct {
	t        *testing.T
	mu       sync.Mutex
	reasons  []string
	inFlight atomic.Int32
	gate     chan struct{}
	err      error
}

func (r *runRecorder) run(ctx context.Context, reason string) error {
	if r.inFlight.Add(1) > 1 {
		r.t.Error("two runs in flight")
	}
	defer r.inFlight.Add(-1)
	r.mu.Lock()
	r.reasons = append(r.reasons, reason)
	gate, err := r.gate, r.err
	r.mu.Unlock()
	if gate != nil {
		select {
		case <-gate:
		case <-ctx.Done():
		}
	}
	return err
}

func (r *runRecorder) got() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]string(nil), r.reasons...)
}

func TestCatchUpLoopRunsAtStartAndOnTheTimer(t *testing.T) {
	rec := &runRecorder{t: t}
	var loop catchUpLoop
	loop.start(context.Background(), 20*time.Millisecond, time.Hour, rec.run)
	defer loop.stop()
	require.Eventually(t, func() bool { return len(rec.got()) >= 3 }, 2*time.Second, 5*time.Millisecond)
	reasons := rec.got()
	assert.Equal(t, catchUpReasonConnect, reasons[0])
	assert.Equal(t, catchUpReasonTimer, reasons[1])
}

func TestCatchUpLoopSecondStartMakesNoSecondScheduler(t *testing.T) {
	rec := &runRecorder{t: t, gate: make(chan struct{})}
	var loop catchUpLoop
	loop.start(context.Background(), time.Hour, time.Hour, rec.run)
	loop.start(context.Background(), time.Hour, time.Hour, rec.run)
	require.Eventually(t, func() bool { return len(rec.got()) == 1 }, time.Second, 5*time.Millisecond)
	time.Sleep(30 * time.Millisecond)
	assert.Len(t, rec.got(), 1)
	close(rec.gate)
	loop.stop()
}

func TestCatchUpLoopFoldsKicks(t *testing.T) {
	gate := make(chan struct{})
	rec := &runRecorder{t: t, gate: gate}
	var loop catchUpLoop
	loop.start(context.Background(), time.Hour, time.Hour, rec.run)
	defer loop.stop()
	require.Eventually(t, func() bool { return len(rec.got()) == 1 }, time.Second, 5*time.Millisecond)
	// Three kicks while the first run is in flight make one more run.
	loop.kickNow(catchUpReasonReconnect)
	loop.kickNow(catchUpReasonReconnect)
	loop.kickNow(catchUpReasonReconnect)
	rec.mu.Lock()
	rec.gate = nil
	rec.mu.Unlock()
	close(gate)
	require.Eventually(t, func() bool { return len(rec.got()) == 2 }, time.Second, 5*time.Millisecond)
	time.Sleep(30 * time.Millisecond)
	assert.Equal(t, []string{catchUpReasonConnect, catchUpReasonReconnect}, rec.got())
}

func TestCatchUpLoopStopEndsItForGood(t *testing.T) {
	rec := &runRecorder{t: t}
	var loop catchUpLoop
	loop.start(context.Background(), 10*time.Millisecond, time.Hour, rec.run)
	require.Eventually(t, func() bool { return len(rec.got()) >= 1 }, time.Second, 5*time.Millisecond)
	loop.stop()
	n := len(rec.got())
	loop.kickNow(catchUpReasonReconnect)
	time.Sleep(50 * time.Millisecond)
	assert.Len(t, rec.got(), n, "no run after stop")
	assert.True(t, loop.stopped)
	loop.stop() // a second stop does nothing

	// Connect after Disconnect starts it again.
	loop.start(context.Background(), time.Hour, time.Hour, rec.run)
	require.Eventually(t, func() bool { return len(rec.got()) == n+1 }, time.Second, 5*time.Millisecond)
	loop.stop()
}

func TestCatchUpLoopStopEndsARunInFlight(t *testing.T) {
	rec := &runRecorder{t: t, gate: make(chan struct{})}
	var loop catchUpLoop
	loop.start(context.Background(), time.Hour, time.Hour, rec.run)
	require.Eventually(t, func() bool { return rec.inFlight.Load() == 1 }, time.Second, 5*time.Millisecond)
	stopped := make(chan struct{})
	go func() {
		loop.stop()
		close(stopped)
	}()
	select {
	case <-stopped:
	case <-time.After(time.Second):
		t.Fatal("stop did not cancel the run in flight")
	}
}

func TestCatchUpLoopRetriesSoonerAfterAFailure(t *testing.T) {
	rec := &runRecorder{t: t, err: errors.New("device offline")}
	var loop catchUpLoop
	loop.start(context.Background(), time.Hour, 10*time.Millisecond, rec.run)
	defer loop.stop()
	require.Eventually(t, func() bool { return len(rec.got()) >= 3 }, 2*time.Second, 5*time.Millisecond)
}

func TestCatchUpLoopRunsTheConnectSweepOnTheFirstSuccessfulRunAfterFailures(t *testing.T) {
	var mu sync.Mutex
	var reasons []string
	run := func(ctx context.Context, reason string) error {
		mu.Lock()
		defer mu.Unlock()
		reasons = append(reasons, reason)
		if len(reasons) <= 3 {
			return errors.New("device offline")
		}
		return nil
	}
	got := func() []string {
		mu.Lock()
		defer mu.Unlock()
		return append([]string(nil), reasons...)
	}
	var loop catchUpLoop
	loop.start(context.Background(), time.Hour, 10*time.Millisecond, run)
	defer loop.stop()

	// A reconnect while the first runs fail keeps the connect reason.
	require.Eventually(t, func() bool { return len(got()) >= 1 }, time.Second, time.Millisecond)
	loop.kickNow(catchUpReasonReconnect)
	require.Eventually(t, func() bool { return len(got()) >= 4 }, 2*time.Second, time.Millisecond)
	assert.Equal(t, []string{
		catchUpReasonConnect, catchUpReasonConnect, catchUpReasonConnect, catchUpReasonConnect,
	}, got()[:4], "the fourth run is the first success, and it still sweeps")

	// After the sweep succeeded, a kick has its own reason.
	loop.kickNow(catchUpReasonReconnect)
	require.Eventually(t, func() bool { return len(got()) >= 5 }, time.Second, time.Millisecond)
	assert.Equal(t, catchUpReasonReconnect, got()[4])
}

func TestRetryWaitDoublesUpToThePeriod(t *testing.T) {
	assert.Equal(t, 30*time.Second, retryWait(catchUpRetry, catchUpEvery, 0))
	assert.Equal(t, time.Minute, retryWait(catchUpRetry, catchUpEvery, 1))
	assert.Equal(t, 2*time.Minute, retryWait(catchUpRetry, catchUpEvery, 2))
	assert.Equal(t, 4*time.Minute, retryWait(catchUpRetry, catchUpEvery, 3))
	assert.Equal(t, catchUpEvery, retryWait(catchUpRetry, catchUpEvery, 4))
	assert.Equal(t, catchUpEvery, retryWait(catchUpRetry, catchUpEvery, 50))
}

func testMessage(id string, at time.Time, format linkedingo.MessageBodyRenderFormat) linkedingo.Message {
	return linkedingo.Message{
		EntityURN:               linkedingo.NewURN("urn:li:msg_message:(urn:li:fsd_profile:ME," + id + ")"),
		DeliveredAt:             jsontime.UM(at),
		MessageBodyRenderFormat: format,
	}
}

// The incident of 2026-12-15: the database holds the user's own messages,
// the newest one included. LinkedIn lists a reply of the other person
// between them. The newest message is known, so the sync never fetched the
// reply. The gap repair finds it.
func TestGapMessagesFindsAReplyBehindAKnownNewestMessage(t *testing.T) {
	base := time.Date(2026, 12, 14, 17, 0, 0, 0, time.UTC)
	ownFirst := testMessage("own-1", base, linkedingo.MessageBodyRenderFormatDefault)
	reply := testMessage("reply-1", base.Add(30*time.Minute), linkedingo.MessageBodyRenderFormatDefault)
	reply2 := testMessage("reply-2", base.Add(40*time.Minute), linkedingo.MessageBodyRenderFormatDefault)
	ownNewest := testMessage("own-2", base.Add(2*time.Hour), linkedingo.MessageBodyRenderFormatDefault)
	known := map[networkid.MessageID]bool{ownFirst.MessageID(): true, ownNewest.MessageID(): true}

	// LinkedIn lists the newest message first.
	page := []linkedingo.Message{ownNewest, reply2, reply, ownFirst}
	gap := gapMessages(page, base, base.Add(24*time.Hour), func(msg linkedingo.Message) bool { return known[msg.MessageID()] })
	require.Len(t, gap, 2)
	assert.Equal(t, reply.MessageID(), gap[0].MessageID(), "oldest first")
	assert.Equal(t, reply2.MessageID(), gap[1].MessageID())
}

func TestGapMessagesSkips(t *testing.T) {
	base := time.Date(2026, 12, 14, 17, 0, 0, 0, time.UTC)
	before := testMessage("before", base.Add(-time.Minute), linkedingo.MessageBodyRenderFormatDefault)
	atOldest := testMessage("at-oldest", base, linkedingo.MessageBodyRenderFormatDefault)
	recalled := testMessage("recalled", base.Add(time.Minute), linkedingo.MessageBodyRenderFormatRecalled)
	system := testMessage("system", base.Add(time.Minute), linkedingo.MessageBodyRenderFormatSystem)
	noURN := linkedingo.Message{DeliveredAt: jsontime.UM(base.Add(time.Minute))}
	noTime := testMessage("no-time", time.Time{}, linkedingo.MessageBodyRenderFormatDefault)
	noTime.DeliveredAt = jsontime.UnixMilli{}
	edited := testMessage("edited", base.Add(time.Minute), linkedingo.MessageBodyRenderFormatEdited)
	tooYoung := testMessage("too-young", base.Add(time.Hour), linkedingo.MessageBodyRenderFormatDefault)

	gap := gapMessages(
		[]linkedingo.Message{before, atOldest, recalled, system, noURN, noTime, edited, tooYoung},
		base,
		base.Add(30*time.Minute),
		func(linkedingo.Message) bool { return false },
	)
	require.Len(t, gap, 1, "only the edited message: an unknown edit still needs its message")
	assert.Equal(t, edited.MessageID(), gap[0].MessageID())
}

func TestIsHistoryRepair(t *testing.T) {
	now := time.Date(2026, 12, 15, 18, 0, 0, 0, time.UTC)
	assert.False(t, isHistoryRepair(now.Add(-time.Minute), now))
	assert.False(t, isHistoryRepair(now.Add(-liveRepairMaxAge), now))
	assert.True(t, isHistoryRepair(now.Add(-liveRepairMaxAge-time.Second), now))
	assert.True(t, isHistoryRepair(now.Add(-26*time.Hour), now), "a reply from the day before is history")
}

func TestMarkHistoryMarksEveryPart(t *testing.T) {
	cm := &bridgev2.ConvertedMessage{Parts: []*bridgev2.ConvertedMessagePart{
		{ID: "text"},
		{ID: "image", Extra: map[string]any{"other": 1}},
	}}
	markHistory(cm)
	for _, part := range cm.Parts {
		assert.Equal(t, true, part.Extra[historyContentKey])
	}
	assert.Equal(t, 1, cm.Parts[1].Extra["other"])
	markHistory(nil)
}

func TestIncomingHealthCountsOnlyWhatTheStreamHadToDeliver(t *testing.T) {
	up := time.Date(2026, 12, 15, 16, 0, 0, 0, time.UTC)
	now := up.Add(10 * time.Minute)
	var h incomingHealth

	assert.False(t, h.missedByStreamAt(up.Add(time.Minute), now), "the stream was down")
	assert.Nil(t, h.info(), "no info while the stream missed nothing")

	h.streamUp(up)
	h.streamUp(up.Add(time.Minute)) // a second connect keeps the first time
	assert.True(t, h.missedByStreamAt(up.Add(time.Minute), now))
	assert.False(t, h.missedByStreamAt(up.Add(-time.Minute), now), "before the stream was up")
	assert.False(t, h.missedByStreamAt(now.Add(-time.Minute), now), "the stream still has time")

	h.addMissed(2, now)
	info, ok := h.info()[incomingStateKey].(map[string]any)
	require.True(t, ok)
	assert.Equal(t, 2, info["missed_by_stream"])
	assert.Equal(t, now.UnixMilli(), info["last_missed_at"])

	h.streamDown()
	assert.False(t, h.missedByStreamAt(up.Add(time.Minute), now))
	assert.NotNil(t, h.info(), "the count stays after the stream goes down")
}

func TestDisconnectMarksTheStreamDown(t *testing.T) {
	firstUp := time.Date(2026, 12, 15, 16, 0, 0, 0, time.UTC)
	var l LinkedInClient
	l.catchUps.start(context.Background(), time.Hour, time.Hour, func(context.Context, string) error { return nil })
	l.incoming.streamUp(firstUp)

	l.stopIncomingSafetyNet()
	assert.True(t, l.catchUps.stopped)

	// The next connection is up 30 minutes later. A message from the gap
	// between the two connections is not a miss of the stream.
	secondUp := firstUp.Add(30 * time.Minute)
	l.incoming.streamUp(secondUp)
	now := secondUp.Add(10 * time.Minute)
	assert.False(t, l.incoming.missedByStreamAt(firstUp.Add(10*time.Minute), now))
	assert.True(t, l.incoming.missedByStreamAt(secondUp.Add(time.Minute), now))
}

func TestNewestPortalsKeepsTheNewest(t *testing.T) {
	now := time.Date(2026, 12, 15, 18, 0, 0, 0, time.UTC)
	type item struct {
		key  networkid.PortalKey
		last time.Time
	}
	var list []item
	for i := 0; i < gapRepairMaxPortals+5; i++ {
		list = append(list, item{networkid.PortalKey{ID: networkid.PortalID(string(rune('a' + i)))}, now.Add(-time.Duration(i) * time.Hour)})
	}
	// Reverse, so the sort has work to do.
	for i, j := 0, len(list)-1; i < j; i, j = i+1, j-1 {
		list[i], list[j] = list[j], list[i]
	}
	keys := newestPortals(list, func(it item) (networkid.PortalKey, time.Time) { return it.key, it.last })
	require.Len(t, keys, gapRepairMaxPortals)
	assert.Equal(t, networkid.PortalID("a"), keys[0].ID)
}

func TestIsPendingPortal(t *testing.T) {
	assert.True(t, isPendingPortal(networkid.PortalID(pendingPrefix+"x")))
	assert.True(t, isPendingPortal(networkid.PortalID(pendingDMPortalIDPrefix+"x")))
	assert.False(t, isPendingPortal("urn:li:msg_conversation:(urn:li:fsd_profile:ME,2-abc)"))
}

func TestNotSentLinkErrorStopsTheRun(t *testing.T) {
	assert.False(t, isNotSentLinkError(errors.New("plain")))
	assert.True(t, isNotSentLinkError(&linkedingo.LinkError{Code: linkedingo.LinkErrorDeviceOffline}))
	assert.False(t, isNotSentLinkError(&linkedingo.LinkError{Code: linkedingo.LinkErrorTunnelLost}))
}
