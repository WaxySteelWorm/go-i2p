package bootstrap

import (
	"context"
	"net/http"
	"testing"
	"time"

	"github.com/go-i2p/go-i2p/lib/config"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// addSlowGood adds a server that sends its bundle after delay.
func (f *fakeReseed) addSlowGood(n int, delay time.Duration) {
	bundle := f.bundle(n)
	f.add(func(w http.ResponseWriter, _ *http.Request) {
		time.Sleep(delay)
		_, _ = w.Write(bundle)
	})
}

// TestGetPeers_OneWorkingReseedServer verifies that the only good answer is used,
// and only after every other configured server was asked.
func TestGetPeers_OneWorkingReseedServer(t *testing.T) {
	f := newFakeReseed(t)
	f.addGood(2)
	for range 5 {
		f.addFailing()
	}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	peers, err := f.bootstrap().GetPeers(ctx, 0)
	require.NoError(t, err)
	assert.Len(t, peers, 2)
	for i, asked := range f.asked {
		assert.Equal(t, int32(1), asked.Load(), "requests to server %d", i)
	}
}

// TestGetPeers_SingleReseedServerIsLastResort verifies that one good answer is not
// used while another server may still give a second one.
func TestGetPeers_SingleReseedServerIsLastResort(t *testing.T) {
	tests := []struct {
		name     string
		silent   int
		slowGood bool
		want     int
	}{
		{name: "second server answers late", slowGood: true, want: 4},
		{name: "others silent until the time limit", silent: 2, want: 2},
		{name: "time limit before every server was asked", silent: 5 * maxConcurrentReseedServers},
	}
	for _, tc := range tests {
		f := newFakeReseed(t)
		f.addGood(2)
		if tc.slowGood {
			f.addSlowGood(2, 2*reseedHedgeDelay)
		}
		for range tc.silent {
			f.addSilent()
		}
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			ctx, cancel := context.WithTimeout(context.Background(), 3*reseedHedgeDelay)
			defer cancel()

			peers, err := f.bootstrap().GetPeers(ctx, 0)
			assert.Equal(t, tc.want == 0, err != nil, "error: %v", err)
			assert.Len(t, peers, tc.want)
		})
	}
}

// TestGetPeers_SingleReseedServerNotEnough covers the cases in which one good
// answer must not be used on its own.
func TestGetPeers_SingleReseedServerNotEnough(t *testing.T) {
	tests := []struct {
		name  string
		setup func(cfg *config.BootstrapConfig)
	}{
		{"more servers configured than the default", func(cfg *config.BootstrapConfig) { cfg.MinReseedServers = 3 }},
		{"intersection strategy", func(cfg *config.BootstrapConfig) { cfg.ReseedStrategy = config.ReseedStrategyIntersection }},
		{"answer below the peer floor", func(cfg *config.BootstrapConfig) { cfg.EmergencyReseedFloor = 3 }},
		{"default peer floor", func(cfg *config.BootstrapConfig) { cfg.EmergencyReseedFloor = 0 }},
	}
	f := newFakeReseed(t)
	f.addGood(2)
	f.addFailing()
	f.addFailing()
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			rb := f.bootstrap()
			tc.setup(rb.config)
			peers, err := rb.MultiServerReseed(context.Background(), 0)
			require.Error(t, err)
			assert.Nil(t, peers)
		})
	}
}

// TestMultiServerReseed_CancelWhileWaitingForSecondServer verifies that a cancelled
// reseed returns no peers, even when one server has answered.
func TestMultiServerReseed_CancelWhileWaitingForSecondServer(t *testing.T) {
	f := newFakeReseed(t)
	f.addGood(2)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	f.add(func(_ http.ResponseWriter, r *http.Request) {
		cancel()
		<-r.Context().Done()
	})

	peers, err := f.bootstrap().MultiServerReseed(ctx, 0)
	require.Error(t, err)
	assert.Nil(t, peers)
}
