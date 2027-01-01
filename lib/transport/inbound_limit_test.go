package transport

import (
	"context"
	"runtime"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/go-i2p/go-i2p/lib/i2np"
	"github.com/go-i2p/logger"
	"github.com/stretchr/testify/assert"
	"golang.org/x/time/rate"
)

// TestInboundCost verifies what a message uses up of a peer's inbound limit.
func TestInboundCost(t *testing.T) {
	var data [i2np.TunnelDataPayloadSize]byte
	for name, tc := range map[string]struct {
		msg  i2np.Message
		want int
	}{
		"tunnel data":    {i2np.NewTunnelDataMessage(1, data), 1},
		"small gateway":  {i2np.NewTunnelGatewayMessage(1, make([]byte, 500)), 1},
		"large gateway":  {i2np.NewTunnelGatewayMessage(1, make([]byte, 30*tunnelMessageSize)), 31},
		"build request":  {i2np.NewBaseI2NPMessage(i2np.I2NPMessageTypeShortTunnelBuild), inboundCostOther},
		"database store": {i2np.NewBaseI2NPMessage(i2np.I2NPMessageTypeDatabaseStore), inboundCostOther},
	} {
		assert.Equal(t, tc.want, inboundCost(tc.msg), name)
	}
}

// TestWaitInbound_EndsWhenSessionCloses verifies that a held back receive worker
// does not keep a closing session waiting.
func TestWaitInbound_EndsWhenSessionCloses(t *testing.T) {
	sc := NewSessionCore(context.Background(), logger.WithField("test", "wait_inbound"))
	sc.inboundLimiter = rate.NewLimiter(rate.Every(time.Hour), inboundCostOther)
	msg := i2np.NewBaseI2NPMessage(i2np.I2NPMessageTypeData)
	assert.NoError(t, sc.WaitInbound(msg))

	done := make(chan error, 1)
	go func() { done <- sc.WaitInbound(msg) }()
	select {
	case <-done:
		t.Fatal("a peer over its limit was not held back")
	case <-time.After(20 * time.Millisecond):
	}

	sc.Cancel()
	select {
	case err := <-done:
		assert.ErrorIs(t, err, context.Canceled)
	case <-time.After(5 * time.Second):
		t.Fatal("still waiting after the session closed")
	}
}

// TestWaitInbound_EndsFlood verifies that a peer that never stays under its limit
// is given up, and that one with a backlog is not.
func TestWaitInbound_EndsFlood(t *testing.T) {
	msg := i2np.NewBaseI2NPMessage(i2np.I2NPMessageTypeDatabaseStore)
	backlog := (defaultInboundRateBurst + 40*defaultInboundRateLimit) / inboundCostOther
	for name, tc := range map[string]struct {
		pause time.Duration // after each backlog
		want  error
	}{
		"flood":    {0, ErrInboundFlood},
		"backlogs": {2 * time.Second, nil},
	} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				sc := NewSessionCore(t.Context(), logger.WithField("test", "flood"))
				start := time.Now()
				var err error
				for i := 1; i <= 3*backlog && err == nil; i++ {
					err = sc.WaitInbound(msg)
					if i%backlog == 0 {
						time.Sleep(tc.pause)
					}
				}
				assert.Equal(t, tc.want, err)
				assert.Greater(t, time.Since(start), maxInboundHold)
			})
		})
	}
}

// TestWaitInbound_LetsOthersRun verifies that a busy peer does not keep the core
// from other sessions between two messages.
func TestWaitInbound_LetsOthersRun(t *testing.T) {
	defer runtime.GOMAXPROCS(runtime.GOMAXPROCS(1))
	sc := NewSessionCore(t.Context(), logger.WithField("test", "others"))
	var ran atomic.Bool
	go ran.Store(true)
	msg := i2np.NewBaseI2NPMessage(i2np.I2NPMessageTypeData)
	for i := 0; i < 100 && !ran.Load(); i++ {
		assert.NoError(t, sc.WaitInbound(msg))
	}
	assert.True(t, ran.Load())
}
