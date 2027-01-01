// Tests for repeating a LeaseSet store that no floodfill acknowledges.

package netdb

import (
	"testing"
	"time"

	common "github.com/go-i2p/common/data"
	"github.com/go-i2p/common/router_info"
	"github.com/go-i2p/go-i2p/lib/i2np"
	"github.com/go-i2p/go-i2p/lib/tunnel"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// floodfillNetDB is a mockNetDB that knows floodfills.
type floodfillNetDB struct {
	*mockNetDB
	floodfills []router_info.RouterInfo
}

func (f *floodfillNetDB) SelectFloodfillRouters(_ common.Hash, count int) ([]router_info.RouterInfo, error) {
	return f.floodfills[:min(count, len(f.floodfills))], nil
}

var testLeaseSetHash = common.Hash{1, 2, 3}

// setupLeaseSetPublisher returns a publisher with more floodfills than a
// LeaseSet may be sent to, and with an inbound tunnel for their answers.
func setupLeaseSetPublisher(t *testing.T, ackTimeout time.Duration) (*Publisher, *floodfillNetDB) {
	t.Helper()
	env := setupPublisherWithTunnel(t, 12345, []common.Hash{{9}})
	db := &floodfillNetDB{mockNetDB: env.db}
	for range maxLeaseSetStoreRounds*env.publisher.floodfillCount + 1 {
		db.floodfills = append(db.floodfills, createValidRouterInfo(t))
	}
	env.publisher.db = db
	env.publisher.leaseSetAckTimeout = ackTimeout
	t.Cleanup(env.publisher.cancel)

	inbound := tunnel.NewTunnelPool(&mockPeerSelector{})
	inbound.AddTunnel(&tunnel.TunnelState{
		ID:        54321,
		Hops:      []common.Hash{{8}},
		State:     tunnel.TunnelReady,
		CreatedAt: time.Now(),
		IsInbound: true,
	})
	env.publisher.SetInboundPool(inbound)
	return env.publisher, db
}

// unansweredStores returns the reply tokens no floodfill has acknowledged.
func unansweredStores(p *Publisher) []uint32 {
	var tokens []uint32
	p.pendingReplyTokens.Range(func(token, _ any) bool {
		tokens = append(tokens, token.(uint32))
		return true
	})
	return tokens
}

func repeatHasEnded(p *Publisher) func() bool {
	return func() bool {
		_, running := p.latestStores.Load(testLeaseSetHash)
		return !running
	}
}

func TestPublishLeaseSet_RepeatsWithoutAck(t *testing.T) {
	p, _ := setupLeaseSetPublisher(t, 10*time.Millisecond)
	require.NoError(t, p.PublishLeaseSet(testLeaseSetHash, []byte("leaseset")))

	limit := maxLeaseSetStoreRounds * p.floodfillCount
	require.Eventually(t, func() bool { return len(unansweredStores(p)) == limit }, 10*time.Second, 5*time.Millisecond,
		"the next closest floodfills should get a LeaseSet nobody acknowledged")
	require.Eventually(t, repeatHasEnded(p), 10*time.Second, 5*time.Millisecond)
	assert.Len(t, unansweredStores(p), limit, "the number of floodfills is bounded")
}

func TestPublishLeaseSet_SkipsUnsuitableFloodfills(t *testing.T) {
	p, db := setupLeaseSetPublisher(t, time.Minute)
	suitable := db.floodfills
	db.floodfills = nil
	for range maxLeaseSetStoreRounds * p.floodfillCount {
		db.floodfills = append(db.floodfills, router_info.RouterInfo{})
	}
	db.floodfills = append(db.floodfills, suitable...)
	require.NoError(t, p.PublishLeaseSet(testLeaseSetHash, []byte("leaseset")))
	assert.Len(t, unansweredStores(p), p.floodfillCount, "the next suitable ones should be used instead")
}

func TestPublishLeaseSet_OneAckIsEnough(t *testing.T) {
	p, _ := setupLeaseSetPublisher(t, time.Minute)
	require.NoError(t, p.PublishLeaseSet(testLeaseSetHash, []byte("leaseset")))

	sent := unansweredStores(p)
	require.Len(t, sent, p.floodfillCount)
	require.NoError(t, p.HandleDeliveryStatus(int(sent[0]), time.Now()))
	require.Eventually(t, repeatHasEnded(p), 10*time.Second, 5*time.Millisecond)
	assert.Len(t, unansweredStores(p), p.floodfillCount-1)
}

func TestRepeatUntilAcked_StopsForNewerStore(t *testing.T) {
	p, db := setupLeaseSetPublisher(t, time.Millisecond)
	p.latestStores.Store(testLeaseSetHash, uint64(2))
	p.repeatUntilAcked(testLeaseSetHash, []byte("old"), i2np.DatabaseStoreTypeLeaseSet2, 1, nil, db.floodfills)

	assert.Empty(t, unansweredStores(p), "an outdated LeaseSet should not be sent again")
	latest, _ := p.latestStores.Load(testLeaseSetHash)
	assert.Equal(t, uint64(2), latest, "the newer store should go on")
}

func TestPublishLeaseSet_NoRepeatWithoutReplyTunnel(t *testing.T) {
	p, _ := setupLeaseSetPublisher(t, time.Millisecond)
	p.SetInboundPool(tunnel.NewTunnelPool(&mockPeerSelector{}))
	require.NoError(t, p.PublishLeaseSet(testLeaseSetHash, []byte("leaseset")))
	assert.Empty(t, unansweredStores(p))
}

func TestStoreLeaseSet_NoRepeatForOthers(t *testing.T) {
	p, _ := setupLeaseSetPublisher(t, time.Millisecond)
	require.NoError(t, p.storeLeaseSet(testLeaseSetHash, []byte("leaseset"), i2np.DatabaseStoreTypeLeaseSet2))

	assert.Len(t, unansweredStores(p), p.floodfillCount)
	assert.True(t, repeatHasEnded(p)(), "only our own LeaseSets should be repeated")
}
