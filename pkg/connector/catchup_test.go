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

func TestWantedInCatchUp(t *testing.T) {
	from := time.Date(2026, 12, 14, 17, 0, 0, 0, time.UTC)
	newest := from.Add(time.Hour)
	def := linkedingo.MessageBodyRenderFormatDefault
	assert.True(t, wantedInCatchUp(testMessage("in", from.Add(time.Minute), def), from, newest))
	assert.True(t, wantedInCatchUp(testMessage("at-newest", newest, def), from, newest))
	assert.True(t, wantedInCatchUp(testMessage("edited", from.Add(time.Minute), linkedingo.MessageBodyRenderFormatEdited), from, newest),
		"an unknown edit still needs its message")
	assert.False(t, wantedInCatchUp(testMessage("at-from", from, def), from, newest), "the watermark holds it")
	assert.False(t, wantedInCatchUp(testMessage("young", newest.Add(time.Second), def), from, newest), "the stream owns it")
	assert.False(t, wantedInCatchUp(testMessage("recalled", from.Add(time.Minute), linkedingo.MessageBodyRenderFormatRecalled), from, newest))
	assert.False(t, wantedInCatchUp(testMessage("system", from.Add(time.Minute), linkedingo.MessageBodyRenderFormatSystem), from, newest))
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
	edges := make(chan linkedingo.LinkPresence)
	l.onlineWatch.start(context.Background(), func(ctx context.Context) <-chan linkedingo.LinkPresence {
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
	}, func(linkedingo.LinkPresence) { l.catchUps.kickNow(catchUpReasonOnline) })
	l.incoming.streamUp(firstUp)

	l.stopIncomingSafetyNet()
	assert.True(t, l.catchUps.stopped)
	assert.Nil(t, l.onlineWatch.cancel, "the online watch ended too")

	// The next connection is up 30 minutes later. A message from the gap
	// between the two connections is not a miss of the stream.
	secondUp := firstUp.Add(30 * time.Minute)
	l.incoming.streamUp(secondUp)
	now := secondUp.Add(10 * time.Minute)
	assert.False(t, l.incoming.missedByStreamAt(firstUp.Add(10*time.Minute), now))
	assert.True(t, l.incoming.missedByStreamAt(secondUp.Add(time.Minute), now))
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

// A full pass drops only the conversations that it read; a delta that
// came during the pass stays for the next one.
func TestDeltaOutsideInboxWaitsForAFullPass(t *testing.T) {
	l := &LinkedInClient{}
	a := linkedingo.Conversation{EntityURN: linkedingo.NewURN("urn:li:msg_conversation:a")}
	b := linkedingo.Conversation{EntityURN: linkedingo.NewURN("urn:li:msg_conversation:b")}
	l.deltaOutsideInbox = []linkedingo.Conversation{a}
	kept := l.keptDeltaOutsideInbox()
	l.deltaOutsideInbox = append(l.deltaOutsideInbox, b)
	l.dropDeltaOutsideInbox(len(kept))
	assert.Equal(t, []linkedingo.Conversation{b}, l.deltaOutsideInbox)
	l.dropDeltaOutsideInbox(5)
	assert.Empty(t, l.deltaOutsideInbox)
}
