//go:build unix

package netdb

import (
	"bytes"
	"context"
	"encoding/binary"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	common "github.com/go-i2p/common/data"
	"github.com/go-i2p/common/router_info"
	"github.com/go-i2p/common/signature"
	"github.com/go-i2p/go-i2p/lib/i2np"
	"github.com/go-i2p/go-i2p/lib/testutil"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// reachableRouterInfo creates a RouterInfo with a complete address.
func reachableRouterInfo(t *testing.T, caps string) *router_info.RouterInfo {
	t.Helper()
	addr := testutil.DefaultRouterAddressConfig()
	addr.Options = map[string]string{"host": "192.0.2.1", "port": "12345"}
	return testutil.CreateSignedTestRouterInfo(t, map[string]string{"caps": caps}, &addr)
}

// saveTestRouterInfos stores count RouterInfos in dir.
func saveTestRouterInfos(t *testing.T, dir, caps string, count int) {
	t.Helper()
	db := NewStdNetDB(dir)
	defer db.Stop()
	require.NoError(t, db.Create())
	for range count {
		require.NoError(t, db.SaveEntry(&Entry{RouterInfo: reachableRouterInfo(t, caps)}))
	}
}

// startTestLoad makes db look as if the load of its files were still running.
func startTestLoad(t *testing.T, db *StdNetDB) (finish func()) {
	t.Helper()
	files := db.listRouterInfoFiles()
	load := newRouterInfoLoad(context.Background(), files)
	db.riLoad.Store(load)
	return sync.OnceFunc(func() {
		db.riLoad.Store(nil)
		close(load.done)
	})
}

// testRouterInfoVersions returns two RouterInfos of one router, the second one newer.
func testRouterInfoVersions(t *testing.T) (older, newer router_info.RouterInfo) {
	t.Helper()
	first, key := testutil.CreateSignedTestRouterInfoAndKey(t, nil, nil)
	second, err := router_info.NewRouterInfo(first.RouterIdentity(), first.Published().Time().Add(time.Minute),
		first.RouterAddresses(), map[string]string{"router.version": "0.9.67", "netId": "2"},
		key, signature.SIGNATURE_TYPE_EDDSA_SHA512_ED25519)
	require.NoError(t, err)
	return *first, *second
}

// TestLoadRouterInfoFiles_StartsBeforeAllAreLoaded verifies that a file that cannot
// be read yet does not hold up a start with enough other RouterInfos.
func TestLoadRouterInfoFiles_StartsBeforeAllAreLoaded(t *testing.T) {
	const count = routerInfosToStart + routerInfoLoadWorkers
	dir := t.TempDir()
	saveTestRouterInfos(t, dir, "LR", count)
	db := NewStdNetDB(dir)
	defer db.Stop()
	last := testutil.CreateSignedTestRouterInfo(t, nil, nil)
	hash, err := last.IdentHash()
	require.NoError(t, err)
	fifo := routerInfoFile{path: db.SkiplistFile(hash), hash: hash}
	files := append(db.listRouterInfoFiles(), fifo)
	require.NoError(t, syscall.Mkfifo(fifo.path, 0o600))

	ready := make(chan struct{})
	go func() {
		db.loadRouterInfoFiles(files)
		close(ready)
	}()
	select {
	case <-ready:
	case <-time.After(time.Minute):
		t.Error("the start waits for every file")
	}

	writer, err := os.OpenFile(fifo.path, os.O_WRONLY, 0)
	require.NoError(t, err)
	require.NoError(t, (&Entry{RouterInfo: last}).Serialize(writer))
	require.NoError(t, writer.Close())
	<-ready
	require.NoError(t, db.waitForRouterInfos(context.Background()))
	assert.Equal(t, count+1, db.Size())
}

// TestLoadExistingRouterInfos_WaitsWithoutUsableRouterInfos verifies that RouterInfos
// that cannot be used in tunnels do not count as enough to start.
func TestLoadExistingRouterInfos_WaitsWithoutUsableRouterInfos(t *testing.T) {
	dir := t.TempDir()
	saveTestRouterInfos(t, dir, "LU", routerInfosToStart+100)
	db := NewStdNetDB(dir)
	defer db.Stop()
	require.NoError(t, db.loadExistingRouterInfos())
	assert.Equal(t, routerInfosToStart+100, db.Size())
}

// TestStop_EndsRouterInfoLoad verifies that Stop ends the load and waits for it, and
// that the next start of the same NetDB loads the rest.
func TestStop_EndsRouterInfoLoad(t *testing.T) {
	const count = routerInfosToStart + routerInfoLoadWorkers + 50
	dir := t.TempDir()
	saveTestRouterInfos(t, dir, "LR", count)
	db := NewStdNetDB(dir)
	files := db.listRouterInfoFiles()
	blocked := files[count-50]
	content, err := os.ReadFile(blocked.path)
	require.NoError(t, err)
	require.NoError(t, os.Remove(blocked.path))
	require.NoError(t, syscall.Mkfifo(blocked.path, 0o600))
	db.loadRouterInfoFiles(files)
	load := db.riLoad.Load()
	require.NotNil(t, load)
	writer, err := os.OpenFile(blocked.path, os.O_WRONLY, 0) // waits for the reader
	require.NoError(t, err)

	stopped := make(chan struct{})
	go func() {
		db.Stop()
		close(stopped)
	}()
	<-load.ctx.Done()
	select {
	case <-stopped:
		t.Error("Stop does not wait for the load")
	case <-time.After(50 * time.Millisecond):
	}
	_, err = writer.Write(content)
	require.NoError(t, err)
	require.NoError(t, writer.Close())
	<-stopped
	assert.Nil(t, db.riLoad.Load())
	assert.Equal(t, count-49, db.Size())

	require.NoError(t, db.Ensure())
	require.NoError(t, db.waitForRouterInfos(context.Background()))
	assert.Equal(t, count, db.Size())
}

// TestRouterInfoLoad_KeepsNewestRouterInfo verifies that neither a file nor a
// message with an older RouterInfo replaces a newer one while files are loading.
func TestRouterInfoLoad_KeepsNewestRouterInfo(t *testing.T) {
	older, newer := testRouterInfoVersions(t)
	hash, err := older.IdentHash()
	require.NoError(t, err)

	for name, versions := range map[string][2]router_info.RouterInfo{
		"newer from network": {older, newer},
		"newer in file":      {newer, older},
	} {
		t.Run(name, func(t *testing.T) {
			db := newTestStdNetDB(t)
			writeRouterInfoFileToNetDB(t, db, versions[0])
			defer startTestLoad(t, db)()

			db.StoreRouterInfo(versions[1])
			file := routerInfoFile{path: db.SkiplistFile(hash), hash: hash}
			db.loadRouterInfoFile(file)

			entry, _ := db.riCache.get(hash)
			require.NotNil(t, entry.RouterInfo)
			assert.Equal(t, newer.Published().Time(), entry.RouterInfo.Published().Time())
			expiry, _ := db.riCache.getExpiry(hash)
			assert.Equal(t, newer.Published().Time().Add(RouterInfoMaxAge), expiry)
			saved, err := db.loadAndParseRouterInfo(file.path)
			require.NoError(t, err)
			assert.Equal(t, newer.Published().Time(), saved.Published().Time())
		})
	}
}

// TestGetRouterInfo_TracksExpirationDuringLoad verifies that a RouterInfo read ahead
// of the load can expire like the others.
func TestGetRouterInfo_TracksExpirationDuringLoad(t *testing.T) {
	db := newTestStdNetDB(t)
	hash := writeRouterInfoFileToNetDB(t, db, *testutil.CreateSignedTestRouterInfo(t, nil, nil))
	defer startTestLoad(t, db)()

	require.NotNil(t, db.GetRouterInfo(hash))
	_, found := db.riCache.getExpiry(hash)
	assert.True(t, found)
}

// TestRouterInfoLoad_LeavesRefreshedPeerOut verifies that the load does not bring
// back a RouterInfo that was dropped as stale.
func TestRouterInfoLoad_LeavesRefreshedPeerOut(t *testing.T) {
	db := newTestStdNetDB(t)
	hash := writeRouterInfoFileToNetDB(t, db, *testutil.CreateSignedTestRouterInfo(t, nil, nil))
	db.RequestRouterInfoRefresh(hash)
	require.NoError(t, db.loadExistingRouterInfos())
	assert.Zero(t, db.Size())
}

// TestSelectFloodfillRouters_DuringLoad verifies that a selection during the load
// finds the same floodfills as one with all files loaded, also where few are near.
func TestSelectFloodfillRouters_DuringLoad(t *testing.T) {
	dir := t.TempDir()
	saveTestRouterInfos(t, dir, "XfR", 12)
	saveTestRouterInfos(t, dir, "LR", 200)
	loaded := NewStdNetDB(dir)
	defer loaded.Stop()
	require.NoError(t, loaded.loadExistingRouterInfos())
	require.Equal(t, 212, loaded.Size())

	for i := range 20 {
		db := NewStdNetDB(dir)
		defer db.Stop()
		defer startTestLoad(t, db)()
		target, count := common.Hash{byte(i * 13), 7}, 1+i%8
		want, err := loaded.SelectFloodfillRouters(target, count)
		require.NoError(t, err)
		got, err := db.SelectFloodfillRouters(target, count)
		require.NoError(t, err)
		assert.Equal(t, hashesOf(want), hashesOf(got))
		assert.Less(t, db.Size(), 212, "reads more files than it needs")
	}
}

// TestReseed_WaitsForRouterInfoLoad verifies that a count that is low only because
// files are still loading does not cause a reseed.
func TestReseed_WaitsForRouterInfoLoad(t *testing.T) {
	db := newTestStdNetDB(t)
	finish := startTestLoad(t, db)
	defer finish()
	bootstrapper := &countingBootstrap{}

	stopped, cancel := context.WithCancel(context.Background())
	cancel()
	require.Error(t, db.ReseedWithContext(stopped, bootstrapper, 2))

	addRouterInfoEntries(db, 3)
	finish()
	require.NoError(t, db.ReseedWithContext(context.Background(), bootstrapper, 2))
	assert.Zero(t, bootstrapper.calls)
}

type countingBootstrap struct{ calls int }

func (b *countingBootstrap) GetPeers(context.Context, int) ([]router_info.RouterInfo, error) {
	b.calls++
	return nil, nil
}

// TestListRouterInfoFiles verifies that the root directory is read too and that
// files with a broken name are left out.
func TestListRouterInfoFiles(t *testing.T) {
	db := newTestStdNetDB(t)
	hash := writeRouterInfoFileToNetDB(t, db, *testutil.CreateSignedTestRouterInfo(t, nil, nil))
	inRoot := filepath.Join(db.Path(), filepath.Base(db.SkiplistFile(hash)))
	require.NoError(t, os.WriteFile(inRoot, nil, 0o600))
	require.NoError(t, os.WriteFile(filepath.Join(db.Path(), "routerInfo-!.dat"), nil, 0o600))

	files := db.listRouterInfoFiles()
	require.Len(t, files, 2)
	if files[0].path != inRoot {
		files[0], files[1] = files[1], files[0]
	}
	assert.Equal(t, inRoot, files[0].path)
	assert.True(t, strings.EqualFold(db.SkiplistFile(hash), files[1].path))
	assert.Equal(t, hash, files[1].hash)
}

// TestListRouterInfoFiles_RandomOrder verifies that a router does not start with the
// same RouterInfos every time.
func TestListRouterInfoFiles_RandomOrder(t *testing.T) {
	dir := t.TempDir()
	saveTestRouterInfos(t, dir, "LR", 50)
	db := NewStdNetDB(dir)
	defer db.Stop()
	first, second := db.listRouterInfoFiles(), db.listRouterInfoFiles()
	assert.ElementsMatch(t, first, second)
	assert.NotEqual(t, first, second)
}

// TestLoadRouterInfoFiles_SkipsBrokenFiles verifies that files that cannot be used
// neither stop the load, before or after the start, nor count as loaded.
func TestLoadRouterInfoFiles_SkipsBrokenFiles(t *testing.T) {
	const count = routerInfosToStart + routerInfoLoadWorkers + 50
	dir := t.TempDir()
	saveTestRouterInfos(t, dir, "LR", count)
	db := NewStdNetDB(dir)
	defer db.Stop()
	valid := db.listRouterInfoFiles()
	content, err := os.ReadFile(valid[0].path)
	require.NoError(t, err)
	changed := bytes.Clone(content)
	changed[len(changed)-1] ^= 1

	broken := []routerInfoFile{{path: filepath.Join(dir, "vanished")}, {path: dir}}
	for name, data := range map[string][]byte{
		"empty":         nil,
		"cut off":       content[:len(content)/2],
		"bad signature": changed,
		"huge":          bytes.Repeat([]byte{0xff}, 10<<20),
		"zeros":         make([]byte, 10<<20),
		"unreadable":    content,
	} {
		path := filepath.Join(dir, name)
		require.NoError(t, os.WriteFile(path, data, 0o600))
		broken = append(broken, routerInfoFile{path: path})
	}
	if os.Geteuid() != 0 {
		require.NoError(t, os.Chmod(filepath.Join(dir, "unreadable"), 0))
	} else {
		require.NoError(t, os.Remove(filepath.Join(dir, "unreadable")))
	}
	for i := range broken {
		broken[i].hash = common.Hash{byte(i), 1}
	}

	db.loadRouterInfoFiles(slices.Concat(broken, valid, broken))
	require.NoError(t, db.waitForRouterInfos(context.Background()))
	assert.Equal(t, count, db.Size())
}

// TestLoadRouterInfoFiles_EndsRunningLoad verifies that a second load ends the first
// one, so that Stop has only one to end.
func TestLoadRouterInfoFiles_EndsRunningLoad(t *testing.T) {
	db := newTestStdNetDB(t)
	first := newRouterInfoLoad(context.Background(), nil)
	db.riLoad.Store(first)
	go func() {
		<-first.ctx.Done()
		close(first.done)
	}()
	db.loadRouterInfoFiles(nil)
	assert.Error(t, first.ctx.Err())
	first.cancel()
}

// TestWaitForRouterInfos_WaitsForNextLoad verifies that the end of a load that was
// replaced by another one is not taken for the end of loading.
func TestWaitForRouterInfos_WaitsForNextLoad(t *testing.T) {
	db := newTestStdNetDB(t)
	first := newRouterInfoLoad(context.Background(), nil)
	close(first.done)
	db.riLoad.Store(first)
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	var waited error
	done := make(chan struct{})
	go func() {
		waited = db.waitForRouterInfos(ctx)
		close(done)
	}()
	time.Sleep(10 * time.Millisecond)
	defer startTestLoad(t, db)()
	<-done
	assert.Error(t, waited)
}

// TestRouterInfosCanBeSelected verifies that the selections find a RouterInfo from a
// file as well as one from the network. They may rely on what [entryCache.put] sets.
func TestRouterInfosCanBeSelected(t *testing.T) {
	ri := *reachableRouterInfo(t, "XfR")
	hash, err := ri.IdentHash()
	require.NoError(t, err)

	for name, add := range map[string]func(*testing.T, *StdNetDB){
		"from file": func(t *testing.T, db *StdNetDB) {
			writeRouterInfoFileToNetDB(t, db, ri)
			require.NoError(t, db.loadExistingRouterInfos())
		},
		"from network": func(t *testing.T, db *StdNetDB) {
			raw, err := ri.Bytes()
			require.NoError(t, err)
			compressed, err := gzipCompress(raw)
			require.NoError(t, err)
			data := append(binary.BigEndian.AppendUint16(nil, uint16(len(compressed))), compressed...)
			require.NoError(t, db.StoreRouterInfoFromMessage(hash, data, i2np.DatabaseStoreTypeRouterInfo))
		},
	} {
		t.Run(name, func(t *testing.T) {
			db := newTestStdNetDB(t)
			add(t, db)

			floodfills, err := db.SelectFloodfillRouters(hash, 1)
			assert.NoError(t, err)
			assert.Len(t, floodfills, 1)
			hops, err := db.SelectPeers(1, nil)
			assert.NoError(t, err)
			assert.Len(t, hops, 1)
		})
	}
}

// TestAddRouterInfoToCache_NewestStays verifies that of two RouterInfos added at the
// same time the newer one stays, with its expiration time.
func TestAddRouterInfoToCache_NewestStays(t *testing.T) {
	older, newer := testRouterInfoVersions(t)
	hash, err := older.IdentHash()
	require.NoError(t, err)

	for range 2000 {
		db := &StdNetDB{riCache: newEntryCache(10, admissionConfig{})}
		start := make(chan struct{})
		var wg sync.WaitGroup
		for _, ri := range []router_info.RouterInfo{older, newer} {
			wg.Go(func() {
				<-start
				db.addRouterInfoToCache(hash, ri)
			})
		}
		close(start)
		wg.Wait()

		entry, _ := db.riCache.get(hash)
		require.Equal(t, newer.Published().Time(), entry.RouterInfo.Published().Time())
		expiry, _ := db.riCache.getExpiry(hash)
		require.Equal(t, newer.Published().Time().Add(RouterInfoMaxAge), expiry)
	}
}
