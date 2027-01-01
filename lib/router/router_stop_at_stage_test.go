// Tests that stop a router at every stage of its start, in every way callers
// do that, and check that nothing is left over.

package router

import (
	"bytes"
	"context"
	"io"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/go-i2p/go-i2p/lib/config"
	"github.com/go-i2p/logger"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// startStages are log messages of the start, in order.
var startStages = []string{
	"step 2/6: initializing lifecycle context",
	"step 5/6: launching mainloop",
	"step 1: initializing core components",
	"NetDB directory",
	"I2CP server started",
	"step 2: wiring inbound handler",
	"step 3: initializing message router",
	"step 4: starting publisher",
	"step 5: starting explorer",
	"step 6: starting floodfill server",
	"step 7: starting SSU2 NAT detection",
	"step 7c: starting reachability loop",
	"starting health monitor",
	"starting session monitors",
	"starting NetDB service watchdog",
}

// stageWatcher is a log output that calls then and closes reached when stage is
// logged. The start goes on afterwards.
type stageWatcher struct {
	stage   string
	then    func()
	reached chan struct{}
	once    sync.Once
}

func (w *stageWatcher) Write(line []byte) (int, error) {
	if bytes.Contains(line, []byte(w.stage)) {
		w.once.Do(func() {
			w.then()
			close(w.reached)
		})
	}
	return len(line), nil
}

// watchStage returns a channel that is closed when the router logs stage.
func watchStage(t *testing.T, stage string) <-chan struct{} {
	t.Helper()
	return atStage(t, stage, func() {})
}

func atStage(t *testing.T, stage string, then func()) <-chan struct{} {
	t.Helper()
	level := log.GetLevel()
	w := &stageWatcher{stage: stage, then: then, reached: make(chan struct{})}
	log.SetOutput(w)
	log.SetLevel(logger.DebugLevel)
	t.Cleanup(func() {
		log.SetLevel(level)
		log.SetOutput(io.Discard)
	})
	return w.reached
}

// concurrently runs all functions at the same time and waits for them.
func concurrently(functions ...func()) {
	var wg sync.WaitGroup
	for _, f := range functions {
		wg.Go(f)
	}
	wg.Wait()
}

func newStageTestRouter(t *testing.T) *Router {
	t.Helper()
	cfg := createTestRouterConfig(t.TempDir())
	cfg.I2CP = &config.I2CPConfig{Enabled: true, Network: "tcp", Address: freeTCPAddress(t), MaxSessions: 10}
	cfg.I2PControl = &config.I2PControlConfig{Enabled: true, Address: freeTCPAddress(t), Password: "test"}
	r, err := CreateRouter(cfg)
	require.NoError(t, err)
	return r
}

func freeTCPAddress(t *testing.T) string {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	defer listener.Close()
	return listener.Addr().String()
}

// assertPortsReleased checks that the addresses the router used are free.
func assertPortsReleased(t *testing.T, r *Router, transportAddrs []net.Addr) {
	t.Helper()
	tcp := []string{r.cfg.I2CP.Address, r.cfg.I2PControl.Address}
	for _, addr := range transportAddrs {
		if udp, ok := addr.(*net.UDPAddr); ok {
			conn, err := net.ListenUDP("udp", udp)
			if assert.NoError(t, err, "UDP port still in use") {
				conn.Close()
			}
			continue
		}
		tcp = append(tcp, addr.String())
	}
	for _, addr := range tcp {
		listener, err := net.Listen("tcp", addr)
		if assert.NoError(t, err, "TCP port still in use") {
			listener.Close()
		}
	}
}

func TestRouterStart_StoppedAtEveryStage(t *testing.T) {
	stops := []struct {
		name string
		stop func(r *Router, cancel context.CancelFunc)
	}{
		{"context", func(_ *Router, cancel context.CancelFunc) { cancel() }},
		{"Stop twice", func(r *Router, _ context.CancelFunc) { r.Stop(); r.Stop() }},
		{"several at once", func(r *Router, cancel context.CancelFunc) {
			concurrently(r.Stop, r.Stop, cancel, func() { _ = r.StopWithContext(context.Background()) })
		}},
		{"Stop and Close at once", func(r *Router, _ context.CancelFunc) {
			concurrently(r.Stop, func() { _ = r.Close() }, func() { _ = r.Close() })
		}},
	}
	before := settledGoroutines(0)
	for i, stage := range startStages {
		how := stops[i%len(stops)]
		t.Run(stage+"/"+how.name, func(t *testing.T) {
			stopAtStage(t, stage, how.stop)
		})
	}
	assert.LessOrEqual(t, settledGoroutines(before), before, "goroutines left behind")
}

// stopAtStage stops a router at a stage of its start, starts it again unless it
// was closed, and checks that Close releases everything.
func stopAtStage(t *testing.T, stage string, stop func(*Router, context.CancelFunc)) {
	r := newStageTestRouter(t)
	var addrs []net.Addr
	for _, tr := range r.transports.Load().GetTransports() {
		addrs = append(addrs, tr.Addr())
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	reached := watchStage(t, stage)
	started := make(chan error, 1)
	go func() { started <- r.StartWithContext(ctx) }()
	select {
	case <-reached:
	case <-time.After(20 * time.Second):
		_ = r.Close()
		require.Fail(t, "the start has no such stage")
	}

	stop(r, cancel)
	if err := requireStartResult(t, started); err != nil {
		assert.ErrorIs(t, err, ErrStartInterrupted)
	}
	r.Stop() // when the start was over before the request came
	assert.False(t, r.IsRunning())

	if r.transports.Load() != nil {
		require.NoError(t, r.Start(), "start after an interrupted start")
		assert.True(t, r.IsRunning())
	}
	assert.NoError(t, r.Close())
	assert.Nil(t, r.netdb)
	assertPortsReleased(t, r, addrs)
}

// Goroutines of a stopped run must not go on in the next one.
func TestRouterStart_WaitsForPreviousRun(t *testing.T) {
	r, err := CreateRouter(createTestRouterConfig(t.TempDir()))
	require.NoError(t, err)
	defer r.Close()
	require.NoError(t, r.Start())
	r.wg.Add(1)

	expired, cancel := context.WithCancel(context.Background())
	cancel()
	require.Error(t, r.StopWithContext(expired), "the run has not ended")

	waiting, stopWaiting := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer stopWaiting()
	assert.ErrorIs(t, r.StartWithContext(waiting), ErrStartInterrupted)
	r.wg.Done()
	assert.NoError(t, r.Start())
}

// An interrupted start must not stop the run of a start that follows at once.
func TestRouterStart_RightAfterStop(t *testing.T) {
	r, err := CreateRouter(createTestRouterConfig(t.TempDir()))
	require.NoError(t, err)
	defer r.Close()
	for range 3 {
		reached := watchStage(t, "step 1: initializing core components")
		first := make(chan error, 1)
		go func() { first <- r.Start() }()
		<-reached
		r.Stop()
		require.NoError(t, r.Start())
		_ = requireStartResult(t, first)
		assert.True(t, r.IsRunning())
		assert.NoError(t, r.ctx.Err(), "the new run was cancelled")
		r.Stop()
	}
}

// Embedders call Close as soon as they see that the router has stopped.
func TestRouterClose_RightAfterStopped(t *testing.T) {
	for range 5 {
		r, err := CreateRouter(createTestRouterConfig(t.TempDir()))
		require.NoError(t, err)
		require.NoError(t, r.Start())
		go r.Stop()
		<-r.Stopped()
		assert.NoError(t, r.Close())
	}
}

// A bounded stop must stay bounded while a start step hangs, and what the start
// adds after that step must not stay alive.
func TestRouterStopWithContext_StartStepHangs(t *testing.T) {
	before := settledGoroutines(0)
	r := newStageTestRouter(t)
	release := make(chan struct{})
	hanging := make(chan struct{})
	atStage(t, "step 3: initializing message router", func() {
		log.SetLevel(logger.PanicLevel) // others must not wait for this message
		close(hanging)
		<-release
	})
	started := make(chan error, 1)
	go func() { started <- r.Start() }()
	<-hanging

	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	stopped := make(chan error, 1)
	go func() { stopped <- r.StopWithContext(ctx) }()
	select {
	case err := <-stopped:
		assert.ErrorIs(t, err, context.DeadlineExceeded)
	case <-time.After(10 * time.Second):
		assert.Fail(t, "StopWithContext ignores its context")
	}
	select {
	case <-r.Stopped():
		assert.Fail(t, "reported as stopped while it is still starting")
	default:
	}

	close(release)
	assert.ErrorIs(t, requireStartResult(t, started), ErrStartInterrupted)
	assert.NoError(t, r.Close())
	assertPortsReleased(t, r, nil)
	assert.LessOrEqual(t, settledGoroutines(before), before, "goroutines left behind")
}
