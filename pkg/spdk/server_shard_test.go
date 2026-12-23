package spdk

import (
	"context"
	"fmt"
	"sync"
	"time"

	. "gopkg.in/check.v1"

	grpccodes "google.golang.org/grpc/codes"
	grpcstatus "google.golang.org/grpc/status"

	"github.com/longhorn/types/pkg/generated/spdkrpc"

	commonbitmap "github.com/longhorn/go-common-libs/bitmap"
	commonnet "github.com/longhorn/go-common-libs/net"
	spdkclient "github.com/longhorn/go-spdk-helper/pkg/spdk/client"
	spdktypes "github.com/longhorn/go-spdk-helper/pkg/spdk/types"

	lhtypes "github.com/longhorn/longhorn-spdk-engine/pkg/types"
)

// newDetachableShard builds a non-exposed, port-less shard so Shard.Delete with
// cleanupRequired=false short-circuits before touching SPDK or the port
// allocator. A UUID is set to stand in for the on-disk lvol that detach must
// preserve.
func newDetachableShard(updateCh chan interface{}, state lhtypes.InstanceState) *Shard {
	shard := NewShard("vol-a", 0, "lvs-a", "lvs-uuid-a", 100*1024*1024, commonnet.IPFamilyUnspecified, updateCh)
	shard.State = state
	shard.UUID = "uuid-a"
	return shard
}

// A repeated ShardCreate with the same unaligned size must reuse the
// cached shard. NewShard rounds the size up to MiB. If the request is
// not rounded too, every retry compares the raw size against the rounded
// one and fails.
func (s *TestSuite) TestGetOrCreateShardReuseAcceptsUnalignedSize(c *C) {
	fmt.Println("Testing Server.getOrCreateShard reuse-path accepts an identical unaligned size")

	// 100,000,000 bytes is 100 MB (decimal), which is NOT a multiple of MiB
	// (1048576). RoundUp will lift it to the next MiB boundary.
	const unalignedSize = uint64(100_000_000)

	srv := &Server{
		shardMap: map[string]*Shard{},
		updateChs: map[lhtypes.InstanceType]chan interface{}{
			lhtypes.InstanceTypeShard: make(chan interface{}, 1),
		},
	}

	req := &spdkrpc.ShardCreateRequest{
		VolumeName: "vol-a",
		SlotIndex:  0,
		SizeBytes:  unalignedSize,
		LvsName:    "lvs-a",
		LvsUuid:    "lvs-uuid-a",
	}

	// There is no live SPDK here, so seed shardMap directly with NewShard
	// (which rounds the size up to MiB). The next call then only runs the
	// reuse check.
	first := NewShard(req.VolumeName, req.SlotIndex, req.LvsName, req.LvsUuid, req.SizeBytes, commonnet.IPFamilyUnspecified, srv.updateChs[lhtypes.InstanceTypeShard])
	srv.shardMap[first.Name] = first

	// The same unaligned size must reuse the cached shard, not fail.
	got, err := srv.getOrCreateShard(req)
	c.Assert(err, IsNil)
	c.Assert(got, NotNil)
	c.Assert(got, Equals, first)
}

// TestGetOrCreateShardReuseRejectsDifferentSize covers the converse: a
// genuinely different size on reuse is still rejected. This is the guard
// the size normalization preserves.
func (s *TestSuite) TestGetOrCreateShardReuseRejectsDifferentSize(c *C) {
	fmt.Println("Testing Server.getOrCreateShard reuse-path rejects a different size")

	srv := &Server{
		shardMap: map[string]*Shard{},
		updateChs: map[lhtypes.InstanceType]chan interface{}{
			lhtypes.InstanceTypeShard: make(chan interface{}, 1),
		},
	}

	first := NewShard("vol-a", 0, "lvs-a", "lvs-uuid-a", 100*1024*1024, commonnet.IPFamilyUnspecified, srv.updateChs[lhtypes.InstanceTypeShard])
	srv.shardMap[first.Name] = first

	req := &spdkrpc.ShardCreateRequest{
		VolumeName: "vol-a",
		SlotIndex:  0,
		SizeBytes:  200 * 1024 * 1024, // 200 MiB, different from cached 100 MiB
		LvsName:    "lvs-a",
		LvsUuid:    "lvs-uuid-a",
	}

	_, err := srv.getOrCreateShard(req)
	c.Assert(err, NotNil)
}

// A healthy detach (cleanupRequired=false) leaves the shard Stopped with its
// lvol preserved, so a later ShardCreate can re-attach to it.
func (s *TestSuite) TestShardDeleteDetachLeavesHealthyShardStopped(c *C) {
	fmt.Println("Testing Shard.Delete detach leaves a healthy shard Stopped with its lvol preserved")

	shard := newDetachableShard(make(chan interface{}, 1), lhtypes.InstanceStateRunning)

	err := shard.Delete(nil, false, nil)
	c.Assert(err, IsNil)
	c.Assert(string(shard.State), Equals, string(lhtypes.InstanceStateStopped))
	c.Assert(shard.UUID, Equals, "uuid-a")
}

// An Error shard keeps its Error state and message across detach. Error is
// terminal by the Expand contract; laundering it to Stopped would let a stale
// cached size slip past the ShardCreate boundary check on re-attach.
func (s *TestSuite) TestShardDeleteDetachPreservesErrorState(c *C) {
	fmt.Println("Testing Shard.Delete detach preserves Error state instead of laundering it to Stopped")

	shard := newDetachableShard(make(chan interface{}, 1), lhtypes.InstanceStateError)
	shard.ErrorMsg = "failed expand"

	err := shard.Delete(nil, false, nil)
	c.Assert(err, IsNil)
	c.Assert(string(shard.State), Equals, string(lhtypes.InstanceStateError))
	c.Assert(shard.ErrorMsg, Equals, "failed expand")
	c.Assert(shard.UUID, Equals, "uuid-a")
}

// On detach the server keeps the cached shard in the map and does not bump the
// generation, so the record survives for the re-attach ShardCreate to reuse.
func (s *TestSuite) TestServerShardDeleteDetachRetainsShard(c *C) {
	fmt.Println("Testing Server.ShardDelete detach retains the cached shard without bumping the generation")

	srv := &Server{
		shardMap: map[string]*Shard{},
		updateChs: map[lhtypes.InstanceType]chan interface{}{
			lhtypes.InstanceTypeShard: make(chan interface{}, 1),
		},
	}
	shard := newDetachableShard(srv.updateChs[lhtypes.InstanceTypeShard], lhtypes.InstanceStateRunning)
	srv.shardMap[shard.Name] = shard
	genBefore := srv.shardMapGen

	_, err := srv.ShardDelete(context.Background(), &spdkrpc.ShardDeleteRequest{
		Name:            shard.Name,
		CleanupRequired: false,
	})
	c.Assert(err, IsNil)
	c.Assert(srv.shardMap[shard.Name], NotNil)
	c.Assert(string(srv.shardMap[shard.Name].State), Equals, string(lhtypes.InstanceStateStopped))
	c.Assert(srv.shardMapGen, Equals, genBefore)
}

// A cleanup delete of an already-absent shard is a no-op: it must not bump the
// generation, otherwise an idempotent re-delete triggers a wasted verify cycle.
func (s *TestSuite) TestServerShardDeleteAbsentShardDoesNotBumpGeneration(c *C) {
	fmt.Println("Testing Server.ShardDelete of an absent shard does not bump the generation")

	srv := &Server{
		shardMap: map[string]*Shard{},
		updateChs: map[lhtypes.InstanceType]chan interface{}{
			lhtypes.InstanceTypeShard: make(chan interface{}, 1),
		},
	}
	genBefore := srv.shardMapGen

	_, err := srv.ShardDelete(context.Background(), &spdkrpc.ShardDeleteRequest{
		Name:            "vol-a-0",
		CleanupRequired: true,
	})
	c.Assert(err, IsNil)
	c.Assert(srv.shardMapGen, Equals, genBefore)
}

// A new shard must get the IP family of the server. The lvstore lookup hook
// replaces the SPDK call of isLvsExist.
func (s *TestSuite) TestGetOrCreateShardUsesServerIPFamily(c *C) {
	fmt.Println("Testing Server.getOrCreateShard gives the server IP family to a new shard")

	origGetLvstore := serverBdevLvolGetLvstore
	defer func() { serverBdevLvolGetLvstore = origGetLvstore }()
	serverBdevLvolGetLvstore = func(cli *spdkclient.Client, lvsName, uuid string) ([]spdktypes.LvstoreInfo, error) {
		return []spdktypes.LvstoreInfo{{Name: "lvs-a", UUID: "lvs-uuid-a"}}, nil
	}

	serverFamily := commonnet.IPFamilyIPv6
	srv := &Server{
		ipFamily: serverFamily,
		shardMap: map[string]*Shard{},
		updateChs: map[lhtypes.InstanceType]chan any{
			lhtypes.InstanceTypeShard: make(chan any, 1),
		},
	}

	shard, err := srv.getOrCreateShard(&spdkrpc.ShardCreateRequest{
		VolumeName: "vol-a",
		SlotIndex:  0,
		SizeBytes:  100 * 1024 * 1024,
		LvsName:    "lvs-a",
		LvsUuid:    "lvs-uuid-a",
	})
	c.Assert(err, IsNil)
	c.Assert(shard, NotNil)
	c.Assert(shard.ipFamily, Equals, serverFamily)
}

type shardCreateResult struct {
	ret *spdkrpc.Shard
	err error
}

func waitShardCreateResult(c *C, ch <-chan shardCreateResult, name string) shardCreateResult {
	select {
	case res := <-ch:
		return res
	case <-time.After(5 * time.Second):
		c.Fatalf("request %s did not return", name)
		return shardCreateResult{}
	}
}

// Two ShardCreate requests for the same shard, the second arriving while the
// first is still inside Shard.Create. Without shardCreateLock each request
// builds its own record, the second fails on the existing lvol, and its
// deferred store replaces the running shard with an Error record.
func (s *TestSuite) TestServerShardCreateConcurrentRequestsShareRecord(c *C) {
	fmt.Println("Testing Server.ShardCreate serializes concurrent requests for the same shard")

	origGetLvstore, origLvolCreate, origGetIP, origExpose := serverBdevLvolGetLvstore, shardBdevLvolCreate, shardGetIPForPod, shardStartExposeBdev
	defer func() {
		serverBdevLvolGetLvstore, shardBdevLvolCreate, shardGetIPForPod, shardStartExposeBdev = origGetLvstore, origLvolCreate, origGetIP, origExpose
	}()

	serverBdevLvolGetLvstore = func(cli *spdkclient.Client, lvsName, uuid string) ([]spdktypes.LvstoreInfo, error) {
		return []spdktypes.LvstoreInfo{{Name: "lvs-a", UUID: "lvs-uuid-a"}}, nil
	}
	shardGetIPForPod = func(commonnet.IPFamily) (string, error) { return "10.0.0.1", nil }
	shardStartExposeBdev = func(*spdkclient.Client, string, string, string, string, string) error { return nil }

	// The first lvol create signals that it has been entered and then blocks
	// until released, holding request A inside Shard.Create. A second create
	// for the same lvol name fails like SPDK does.
	var (
		lvolCreateMu    sync.Mutex
		lvolCreateCalls int
		lvolNames       = map[string]bool{}
	)
	entered := make(chan struct{})
	release := make(chan struct{})
	shardBdevLvolCreate = func(cli *spdkclient.Client, lvsUUID, lvolName string, sizeInMib uint64) (string, error) {
		lvolCreateMu.Lock()
		lvolCreateCalls++
		call := lvolCreateCalls
		exists := lvolNames[lvolName]
		lvolNames[lvolName] = true
		lvolCreateMu.Unlock()

		if exists {
			return "", fmt.Errorf("lvol with name %s already exists", lvolName)
		}
		if call == 1 {
			close(entered)
			select {
			case <-release:
			case <-time.After(5 * time.Second):
				return "", fmt.Errorf("timed out waiting for release")
			}
		}
		return "uuid-" + lvolName, nil
	}

	portAllocator, err := commonbitmap.NewBitmap(20001, 20002)
	c.Assert(err, IsNil)
	srv := &Server{
		shardMap:      map[string]*Shard{},
		portAllocator: portAllocator,
		updateChs: map[lhtypes.InstanceType]chan any{
			lhtypes.InstanceTypeShard: make(chan any, 4),
		},
	}
	newReq := func() *spdkrpc.ShardCreateRequest {
		return &spdkrpc.ShardCreateRequest{
			VolumeName: "vol-a",
			SlotIndex:  0,
			SizeBytes:  100 * 1024 * 1024,
			LvsName:    "lvs-a",
			LvsUuid:    "lvs-uuid-a",
		}
	}

	resA := make(chan shardCreateResult, 1)
	go func() {
		ret, err := srv.ShardCreate(context.Background(), newReq())
		resA <- shardCreateResult{ret: ret, err: err}
	}()
	select {
	case <-entered:
	case <-time.After(5 * time.Second):
		c.Fatal("request A did not reach lvol create")
	}

	resB := make(chan shardCreateResult, 1)
	go func() {
		ret, err := srv.ShardCreate(context.Background(), newReq())
		resB <- shardCreateResult{ret: ret, err: err}
	}()
	// Give B time to reach the create lock, or lvol create without the fix,
	// before A is allowed to finish.
	time.Sleep(50 * time.Millisecond)
	close(release)

	a := waitShardCreateResult(c, resA, "A")
	b := waitShardCreateResult(c, resB, "B")

	c.Assert(a.err, IsNil)
	c.Assert(a.ret, NotNil)
	c.Assert(a.ret.State, Equals, spdkrpc.EcSlotState_EC_SLOT_STATE_NORMAL)
	c.Assert(a.ret.Port, Equals, int32(20001))

	c.Assert(b.ret, IsNil)
	c.Assert(grpcstatus.Code(b.err), Equals, grpccodes.AlreadyExists)

	lvolCreateMu.Lock()
	calls := lvolCreateCalls
	lvolCreateMu.Unlock()
	c.Assert(calls, Equals, 1)

	srv.RLock()
	shard := srv.shardMap[GetShardName("vol-a", 0)]
	srv.RUnlock()
	c.Assert(shard, NotNil)
	shard.RLock()
	state, port := shard.State, shard.Port
	shard.RUnlock()
	c.Assert(state, Equals, lhtypes.InstanceState(lhtypes.InstanceStateRunning))
	c.Assert(port, Equals, int32(20001))

	// Only one port was taken from the allocator.
	next, _, err := portAllocator.AllocateRange(1)
	c.Assert(err, IsNil)
	c.Assert(next, Equals, int32(20002))
}
