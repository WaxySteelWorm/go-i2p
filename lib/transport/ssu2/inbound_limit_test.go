package ssu2

import (
	"testing"
	"testing/synctest"
	"time"

	"github.com/go-i2p/go-i2p/lib/transport"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestSession_BusyPeerIsHeldBack verifies that a peer that sends more than its
// limit loses neither messages nor its session.
func TestSession_BusyPeerIsHeldBack(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping loopback test in short mode")
	}
	server, client, cancel := makeTestSession(t)
	defer cancel()
	defer server.Close()
	defer client.Close()

	for id := range 600 { // more than the burst
		msg := newTestI2NPMessage([]byte("busy"))
		msg.SetMessageID(id + 1)
		frame, err := FrameI2NPForSSU2(msg)
		require.NoError(t, err)
		require.NoError(t, client.dispatchReceived(frame), "message %d", id+1)

		got, err := client.ReadNextI2NP()
		require.NoError(t, err)
		require.Equal(t, id+1, got.MessageID())
	}
	assert.True(t, client.IsAlive())
}

// TestSession_FloodingPeerIsClosed verifies that a peer that never slows down
// loses its session.
func TestSession_FloodingPeerIsClosed(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := newTrackingOnlySession()
		s.SessionCore = transport.NewSessionCore(t.Context(), newTestLogger("flood"))
		start := time.Now()
		var err error
		for id := 1; id <= 20000 && err == nil; id++ { // 76 seconds' worth
			msg := newTestI2NPMessage([]byte("flood"))
			msg.SetMessageID(id)
			frame, frameErr := FrameI2NPForSSU2(msg)
			require.NoError(t, frameErr)
			if err = s.dispatchReceived(frame); err == nil {
				<-s.RecvChan()
			}
		}
		assert.ErrorIs(t, err, transport.ErrInboundFlood)
		assert.Greater(t, time.Since(start), 50*time.Second)
		synctest.Wait()
		assert.False(t, s.IsAlive())
	})
}
