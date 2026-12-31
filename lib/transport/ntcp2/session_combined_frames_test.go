package ntcp2

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/go-i2p/go-i2p/lib/i2np"
	"github.com/go-i2p/logger"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// slowConn records the frames written to it. The first write waits for release.
type slowConn struct {
	*mockSetupConn
	started, release chan struct{}
	once             sync.Once
	mu               sync.Mutex
	frames           [][]byte
	failFrom         int // writes from this one on fail, 0 = none
}

func newSlowConn() *slowConn {
	return &slowConn{mockSetupConn: newMockSetupConn(), started: make(chan struct{}), release: make(chan struct{})}
}

func (c *slowConn) Write(b []byte) (int, error) {
	c.once.Do(func() { close(c.started); <-c.release })
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.failFrom > 0 && len(c.frames)+1 >= c.failFrom {
		return 0, errors.New("broken pipe")
	}
	c.frames = append(c.frames, append([]byte(nil), b...))
	return len(b), nil
}

// sent returns the IDs of the messages in each frame and the bytes of all frames.
func (c *slowConn) sent(t *testing.T) (ids [][]int, size int) {
	t.Helper()
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, frame := range c.frames {
		blocks, err := ParseBlocks(frame)
		require.NoError(t, err)
		require.NoError(t, ValidateDataPhaseBlockOrder(blocks))
		var inFrame []int
		for _, block := range blocks {
			if block.Type == BlockTypeI2NP {
				msg, err := i2np.ParseInboundShortI2NP(block.Data)
				require.NoError(t, err)
				inFrame = append(inFrame, msg.MessageID())
			}
		}
		ids, size = append(ids, inFrame), size+len(frame)
	}
	return ids, size
}

// sendWaiting queues messages with IDs from 1 and the given body sizes while
// the first one is being written, then lets the connection go on.
func sendWaiting(t *testing.T, conn *slowConn, sizes ...int) *NTCP2Session {
	t.Helper()
	session := NewNTCP2Session(conn, context.Background(), logger.WithField("test", t.Name()))
	t.Cleanup(func() { _ = session.Close() })
	for i, size := range sizes {
		msg := i2np.NewBaseI2NPMessage(i2np.I2NPMessageTypeData)
		msg.SetMessageID(i + 1)
		msg.SetData(make([]byte, size))
		require.NoError(t, session.QueueSendI2NP(msg))
		if i == 0 {
			<-conn.started
		}
	}
	close(conn.release)
	return session
}

// TestSendWorker_CombinesWaitingMessages verifies that messages that wait share
// frames up to the limit, in order, and that all counters stay right.
func TestSendWorker_CombinesWaitingMessages(t *testing.T) {
	const tunnelData = 4 + i2np.TunnelDataPayloadSize
	conn := newSlowConn()
	session := sendWaiting(t, conn,
		tunnelData,
		tunnelData, tunnelData, tunnelData, tunnelData, tunnelData,
		tunnelData, 100, 20000,
		100, ntcp2SpecMaxFrameSize, 100)

	sent := func() uint64 { n, _ := session.GetTrafficStats(); return n }
	waitUntil(t, 5*time.Second, "all messages are sent", func() bool { return sent() >= 11 })
	assert.Zero(t, session.SendQueueSize())
	ids, size := conn.sent(t)
	assert.Equal(t, [][]int{{1}, {2, 3, 4, 5, 6}, {7, 8}, {9}, {10, 12}}, ids)
	bytesSent, _ := session.GetBandwidthStats()
	assert.EqualValues(t, size, bytesSent)
	assert.EqualValues(t, 11, sent())
	assert.EqualValues(t, 1, session.DroppedMessages(), "only the message too large for a frame")
}

// TestSendWorker_FailedWriteOfCombinedFrame verifies that a failed write closes
// the session and leaves nothing in the queue.
func TestSendWorker_FailedWriteOfCombinedFrame(t *testing.T) {
	conn := newSlowConn()
	conn.failFrom = 2
	session := sendWaiting(t, conn, 100, 100, 100, 6000, 100)

	waitUntil(t, 5*time.Second, "session is closed", conn.isClosed)
	ids, size := conn.sent(t)
	assert.Equal(t, [][]int{{1}}, ids)
	bytesSent, _ := session.GetBandwidthStats()
	assert.EqualValues(t, size, bytesSent)
	assert.False(t, session.IsAlive())
	waitUntil(t, 5*time.Second, "send queue is empty", func() bool { return session.SendQueueSize() == 0 })
}
