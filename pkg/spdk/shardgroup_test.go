package spdk

import (
	"context"
	"fmt"
	"time"

	grpccodes "google.golang.org/grpc/codes"
	grpcstatus "google.golang.org/grpc/status"
	. "gopkg.in/check.v1"

	"github.com/longhorn/go-spdk-helper/pkg/jsonrpc"
	"github.com/longhorn/types/pkg/generated/spdkrpc"

	commonnet "github.com/longhorn/go-common-libs/net"
	spdkclient "github.com/longhorn/go-spdk-helper/pkg/spdk/client"
	spdktypes "github.com/longhorn/go-spdk-helper/pkg/spdk/types"

	"github.com/longhorn/longhorn-spdk-engine/pkg/types"
)

// TestCopyEcCountersFromBdevInfoMapping verifies that each of the 18 EC
// counters lands in its correct proto field. Distinct values per source
// field catch any cross-wiring at the helper boundary; a zero remaining on
// EcStatus after the copy means the helper missed that field.
func (s *TestSuite) TestCopyEcCountersFromBdevInfoMapping(c *C) {
	fmt.Println("Testing copyEcCountersFromBdevInfo maps all 18 EC counters")

	info := &spdktypes.BdevEcInfo{
		UnmapsSubmitted:            101,
		UnmapsCompleted:            102,
		UnmapsDeferredBusy:         103,
		UnmapsViaWriteZeros:        104,
		UnmapFanoutMisses:          105,
		UnmappedStripes:            106,
		DegradedReadEioDirty:       201,
		DegradedReadsReconstructed: 202,
		RmwTotal:                   301,
		RmwDeferredScrub:           302,
		RmwDeferredDirty:           303,
		RmwDeferredInflight:        304,
		FullStripeWrites:           401,
		FullStripeWritesDeferred:   402,
		UnmapsFailed:               501,
		UnmappedReadsSynthesized:   502,
		WritesIntoUnmapped:         503,
		WritesIntoUnmappedFailed:   504,
	}

	status := &spdkrpc.EcStatus{}
	copyEcCountersFromBdevInfo(status, info)

	// UNMAP fan-out
	c.Assert(status.UnmapsSubmitted, Equals, uint64(101))
	c.Assert(status.UnmapsCompleted, Equals, uint64(102))
	c.Assert(status.UnmapsDeferredBusy, Equals, uint64(103))
	c.Assert(status.UnmapsViaWriteZeros, Equals, uint64(104))
	c.Assert(status.UnmapFanoutMisses, Equals, uint64(105))
	c.Assert(status.UnmappedStripes, Equals, uint64(106))

	// Degraded reads - DegradedReadEioDirty is the alert-grade signal
	c.Assert(status.DegradedReadEioDirty, Equals, uint64(201))
	c.Assert(status.DegradedReadsReconstructed, Equals, uint64(202))

	// RMW pressure
	c.Assert(status.RmwTotal, Equals, uint64(301))
	c.Assert(status.RmwDeferredScrub, Equals, uint64(302))
	c.Assert(status.RmwDeferredDirty, Equals, uint64(303))
	c.Assert(status.RmwDeferredInflight, Equals, uint64(304))

	// Full-stripe writes
	c.Assert(status.FullStripeWrites, Equals, uint64(401))
	c.Assert(status.FullStripeWritesDeferred, Equals, uint64(402))

	// UNMAP and write-into-unmapped counters. WritesIntoUnmappedFailed is the
	// one worth alerting on: the write reached disk, but the stripe stayed
	// marked unmapped, so later reads return zeros instead of that data.
	c.Assert(status.UnmapsFailed, Equals, uint64(501))
	c.Assert(status.UnmappedReadsSynthesized, Equals, uint64(502))
	c.Assert(status.WritesIntoUnmapped, Equals, uint64(503))
	c.Assert(status.WritesIntoUnmappedFailed, Equals, uint64(504))
}

// TestCopyEcCountersFromBdevInfoZeroValues exercises the all-zero path
// (fresh array, no traffic yet) to confirm zero is propagated, not skipped.
func (s *TestSuite) TestCopyEcCountersFromBdevInfoZeroValues(c *C) {
	fmt.Println("Testing copyEcCountersFromBdevInfo preserves zero values")

	status := &spdkrpc.EcStatus{
		// Pre-populate with non-zero to verify the helper overwrites.
		UnmapsSubmitted:      999,
		DegradedReadEioDirty: 999,
	}
	info := &spdktypes.BdevEcInfo{}
	copyEcCountersFromBdevInfo(status, info)

	c.Assert(status.UnmapsSubmitted, Equals, uint64(0))
	c.Assert(status.DegradedReadEioDirty, Equals, uint64(0))
	c.Assert(status.RmwTotal, Equals, uint64(0))
	c.Assert(status.FullStripeWrites, Equals, uint64(0))
}

// TestCopyEcHealthFromBdevInfo verifies that a failed slot and the rebuild
// progress reach the proto response. The controller only marks a shard failed
// when it sees the slot state here.
func (s *TestSuite) TestCopyEcHealthFromBdevInfo(c *C) {
	fmt.Println("Testing copyEcHealthFromBdevInfo maps EC state, rebuild progress and slot states")

	info := &spdktypes.BdevEcInfo{
		State:             spdktypes.BdevEcStateDegraded,
		RebuildInProgress: true,
		RebuildProgress: &spdktypes.BdevEcRebuildProgress{
			CurrentSlot:     2,
			CurrentStripe:   30,
			NumStripes:      100,
			StripesRebuilt:  25,
			SlotsToRebuild:  1,
			PercentComplete: 24,
		},
		BaseBdevs: []spdktypes.EcBaseBdev{
			{Slot: 0, Role: spdktypes.BdevEcSlotRoleData, State: spdktypes.BdevEcSlotStateNormal, Name: "shard-0n1"},
			{Slot: 1, Role: spdktypes.BdevEcSlotRoleData, State: spdktypes.BdevEcSlotStateFailed, Name: "<failed>"},
			{Slot: 2, Role: spdktypes.BdevEcSlotRoleParity, State: spdktypes.BdevEcSlotStateReplacing, Name: "shard-2n1"},
		},
	}

	status := &spdkrpc.EcStatus{}
	copyEcHealthFromBdevInfo(status, info)

	c.Assert(status.State, Equals, spdkrpc.EcState_EC_STATE_DEGRADED)
	c.Assert(status.RebuildInProgress, Equals, true)
	c.Assert(status.RebuildProgress, NotNil)
	c.Assert(status.RebuildProgress.CurrentSlot, Equals, uint32(2))
	c.Assert(status.RebuildProgress.CurrentStripe, Equals, uint64(30))
	c.Assert(status.RebuildProgress.NumStripes, Equals, uint64(100))
	c.Assert(status.RebuildProgress.StripesRebuilt, Equals, uint64(25))
	c.Assert(status.RebuildProgress.SlotsToRebuild, Equals, uint32(1))
	c.Assert(status.RebuildProgress.PercentComplete, Equals, uint32(24))
	c.Assert(status.Slots, HasLen, 3)

	c.Assert(status.Slots[0].SlotIndex, Equals, uint32(0))
	c.Assert(status.Slots[0].Role, Equals, spdkrpc.EcSlotRole_EC_SLOT_ROLE_DATA)
	c.Assert(status.Slots[0].State, Equals, spdkrpc.EcSlotState_EC_SLOT_STATE_NORMAL)
	c.Assert(status.Slots[0].BdevName, Equals, "shard-0n1")

	c.Assert(status.Slots[1].SlotIndex, Equals, uint32(1))
	c.Assert(status.Slots[1].Role, Equals, spdkrpc.EcSlotRole_EC_SLOT_ROLE_DATA)
	c.Assert(status.Slots[1].State, Equals, spdkrpc.EcSlotState_EC_SLOT_STATE_FAILED)

	c.Assert(status.Slots[2].SlotIndex, Equals, uint32(2))
	c.Assert(status.Slots[2].Role, Equals, spdkrpc.EcSlotRole_EC_SLOT_ROLE_PARITY)
	c.Assert(status.Slots[2].State, Equals, spdkrpc.EcSlotState_EC_SLOT_STATE_REPLACING)

	// SPDK returns no progress when no rebuild is running.
	status = &spdkrpc.EcStatus{}
	copyEcHealthFromBdevInfo(status, &spdktypes.BdevEcInfo{State: spdktypes.BdevEcStateOnline})
	c.Assert(status.RebuildInProgress, Equals, false)
	c.Assert(status.RebuildProgress, IsNil)
}

// TestEcUsableFitsSpecBoundary pins the exact equality boundary of the
// create-time capacity guard: usable == spec must pass (zero slack is the
// correctly-provisioned case), and any shortfall must fail.
func (s *TestSuite) TestEcUsableFitsSpecBoundary(c *C) {
	fmt.Println("Testing ecUsableFitsSpec equality boundary and shortfall")

	const blockSize = uint32(4096)
	const blocks = uint64(1000)
	usable := blocks * uint64(blockSize)

	// Exact fit passes (minimum slack for a correct volume is 0).
	c.Assert(ecUsableFitsSpec(blocks, blockSize, usable), Equals, true)
	// One byte short fails.
	c.Assert(ecUsableFitsSpec(blocks, blockSize, usable+1), Equals, false)
	// Comfortably oversized passes.
	c.Assert(ecUsableFitsSpec(blocks, blockSize, usable-uint64(blockSize)), Equals, true)
	// Large capacity (no uint overflow at realistic EC sizes).
	c.Assert(ecUsableFitsSpec(1<<40, blockSize, (1<<40)*uint64(blockSize)), Equals, true)
}

// TestEcUsableCreationCapBoundary pins the creation-cap boundary to the
// cluster-floored comparison SPDK and admission (ValidateECCreationSize)
// use: a partial cluster over the raw cap still passes; one whole cluster
// over fails.
func (s *TestSuite) TestEcUsableCreationCapBoundary(c *C) {
	fmt.Println("Testing ecUsableExceedsCreationCap cluster-floored boundary")

	cap := uint64(spdktypes.EcLvstoreMaxCreationSize)
	cluster := uint64(spdktypes.EcLvstoreClusterSize)

	// At the cap passes.
	c.Assert(ecUsableExceedsCreationCap(cap), Equals, false)
	// A partial cluster over passes: SPDK floors the device to clusters.
	c.Assert(ecUsableExceedsCreationCap(cap+cluster-1), Equals, false)
	// One whole cluster over fails.
	c.Assert(ecUsableExceedsCreationCap(cap+cluster), Equals, true)
}

// TestDiscoveredSpecSize pins the resume rule for salvage after an
// interrupted expansion: a head smaller than the requested spec wins (the
// expansion must re-run from the head size); a head at or above the spec
// keeps the requested size (clean path or SPDK cluster rounding).
func (s *TestSuite) TestDiscoveredSpecSize(c *C) {
	fmt.Println("Testing discoveredSpecSize resume rule")

	const gib = uint64(1 << 30)

	// Interrupted expansion: head still at the old size.
	c.Assert(discoveredSpecSize(10*gib, 20*gib), Equals, 10*gib)
	// Clean path: head matches the spec.
	c.Assert(discoveredSpecSize(10*gib, 10*gib), Equals, 10*gib)
	// Cluster rounding: head slightly larger than the spec.
	c.Assert(discoveredSpecSize(10*gib+2*1024*1024, 10*gib), Equals, 10*gib)
	// One byte short is still a pending expansion.
	c.Assert(discoveredSpecSize(10*gib-1, 10*gib), Equals, 10*gib-1)
}

// TestLvstoreUsableFitsSpecBoundary covers the equality boundary and the
// production failure geometry: the 33 GiB head needed 8448 clusters, but
// blobstore metadata left only 8439.
func (s *TestSuite) TestLvstoreUsableFitsSpecBoundary(c *C) {
	fmt.Println("Testing lvstoreUsableFitsSpec equality boundary and the production geometry")

	const clusterSize = uint64(4 << 20)
	const spec = uint64(33 << 30)

	// Exact fit passes: 8448 clusters back a 33 GiB head with zero slack.
	c.Assert(lvstoreUsableFitsSpec(8448, clusterSize, spec), Equals, true)
	// The production failure: blobstore metadata took 9 of the 8448 clusters.
	c.Assert(lvstoreUsableFitsSpec(8439, clusterSize, spec), Equals, false)
	// One byte short fails.
	c.Assert(lvstoreUsableFitsSpec(1000, clusterSize, 1000*clusterSize+1), Equals, false)
}

func (s *TestSuite) TestShardGroupExpandPreconditions(c *C) {
	const initialSize = uint64(4 << 20)

	cases := []struct {
		name     string
		state    types.InstanceState
		target   uint64
		wantErr  bool
		wantCode grpccodes.Code // checked only when not codes.OK
	}{
		{"rejects pending", types.InstanceStatePending, 8 << 20, true, grpccodes.FailedPrecondition},
		{"rejects stopped", types.InstanceStateStopped, 8 << 20, true, grpccodes.FailedPrecondition},
		{"rejects error", types.InstanceStateError, 8 << 20, true, grpccodes.FailedPrecondition},
		{"rejects unaligned size", types.InstanceStateRunning, 8<<20 + 1, true, grpccodes.OK},
		{"rejects shrink", types.InstanceStateRunning, 2 << 20, true, grpccodes.OK},
		// SpecSize is committed only after the full expansion chain succeeds,
		// so being at the target size means there is nothing to do.
		{"no-op at target size", types.InstanceStateRunning, initialSize, false, grpccodes.OK},
	}

	for _, tc := range cases {
		fmt.Println("Testing ShardGroup.Expand:", tc.name)

		sg := NewShardGroup(context.Background(), "sg-1", "vol-1", initialSize, 2, 1, 64,
			map[string]*ShardEndpoint{}, commonnet.IPFamilyUnspecified, false, make(chan interface{}, 1))
		sg.State = tc.state

		err := sg.Expand(nil, tc.target, 0)
		if tc.wantErr {
			c.Assert(err, NotNil, Commentf("case=%s", tc.name))
			if tc.wantCode != grpccodes.OK {
				c.Assert(grpcstatus.Code(err), Equals, tc.wantCode, Commentf("case=%s", tc.name))
			}
		} else {
			c.Assert(err, IsNil, Commentf("case=%s", tc.name))
		}
		// SpecSize is never mutated on a rejected or no-op Expand.
		c.Assert(sg.SpecSize, Equals, initialSize, Commentf("case=%s", tc.name))
	}
}

func (s *TestSuite) TestExceedsInPlaceGrowthCeilingBoundary(c *C) {
	fmt.Println("Testing exceedsInPlaceGrowthCeiling boundary and the unknown-creation-size fail-open")

	const creationSize = uint64(4 << 30)
	ceiling := uint64(spdktypes.EcLvstoreMaxGrowthFactor) * creationSize

	// Exactly 10x is allowed (ceiling is inclusive).
	c.Assert(exceedsInPlaceGrowthCeiling(ceiling, creationSize), Equals, false)
	// One MiB past the ceiling is rejected.
	c.Assert(exceedsInPlaceGrowthCeiling(ceiling+1<<20, creationSize), Equals, true)
	// Unknown creation size never rejects.
	c.Assert(exceedsInPlaceGrowthCeiling(1<<60, 0), Equals, false)
}

// TestShardGroupExpandGrowthCeilingPreflight verifies the ceiling rejection
// happens before any SPDK call: a nil spdkClient would panic otherwise.
func (s *TestSuite) TestShardGroupExpandGrowthCeilingPreflight(c *C) {
	fmt.Println("Testing ShardGroup.Expand rejects beyond-ceiling targets before any SPDK call")

	const creationSize = uint64(4 << 20)
	sg := NewShardGroup(context.Background(), "sg-1", "vol-1", creationSize, 2, 1, 64,
		map[string]*ShardEndpoint{}, commonnet.IPFamilyUnspecified, false, make(chan interface{}, 1))
	sg.State = types.InstanceStateRunning

	overCeiling := uint64(spdktypes.EcLvstoreMaxGrowthFactor)*creationSize + 1<<20
	err := sg.Expand(nil, overCeiling, creationSize)
	c.Assert(err, NotNil)
	c.Assert(grpcstatus.Code(err), Equals, grpccodes.FailedPrecondition)
	// The volume is untouched and no update is broadcast.
	c.Assert(sg.SpecSize, Equals, creationSize)
	c.Assert(len(sg.UpdateCh), Equals, 0)
}

// TestShardGroupExpandPrecheckGrowthCeilingGate verifies the precheck rejects
// beyond-ceiling targets before any SPDK call: a nil spdkClient would panic
// otherwise.
func (s *TestSuite) TestShardGroupExpandPrecheckGrowthCeilingGate(c *C) {
	fmt.Println("Testing ShardGroup.ExpandPrecheck rejects beyond-ceiling targets before any SPDK call")

	const creationSize = uint64(4 << 20)
	sg := NewShardGroup(context.Background(), "sg-1", "vol-1", creationSize, 2, 1, 64,
		map[string]*ShardEndpoint{}, commonnet.IPFamilyUnspecified, false, make(chan interface{}, 1))
	sg.State = types.InstanceStateRunning

	overCeiling := uint64(spdktypes.EcLvstoreMaxGrowthFactor)*creationSize + 1<<20
	required, err := sg.ExpandPrecheck(nil, overCeiling, creationSize)
	c.Assert(err, NotNil)
	c.Assert(grpcstatus.Code(err), Equals, grpccodes.FailedPrecondition)
	c.Assert(required, Equals, false)

	// At or below the current size the precheck short-circuits to "no
	// expansion required" before the ceiling gate.
	required, err = sg.ExpandPrecheck(nil, creationSize, creationSize)
	c.Assert(err, IsNil)
	c.Assert(required, Equals, false)
}

func (s *TestSuite) TestShardGroupExpandDoesNotBroadcastWithoutSizeChange(c *C) {
	fmt.Println("Testing ShardGroup.Expand does not broadcast an update when SpecSize is unchanged")

	sg := NewShardGroup(context.Background(), "sg-1", "vol-1", 4<<20, 2, 1, 64,
		map[string]*ShardEndpoint{}, commonnet.IPFamilyUnspecified, false, make(chan interface{}, 1))
	sg.State = types.InstanceStateRunning

	// No-op at target size and rejected shrink both leave SpecSize untouched.
	c.Assert(sg.Expand(nil, 4<<20, 0), IsNil)
	c.Assert(sg.Expand(nil, 2<<20, 0), NotNil)
	c.Assert(len(sg.UpdateCh), Equals, 0)
}

func (s *TestSuite) TestShardGroupSnapshotDeleteRejectsNonRunningState(c *C) {
	fmt.Println("Testing ShardGroup.SnapshotDelete rejects non-running states without broadcasting")

	for _, state := range []types.InstanceState{
		types.InstanceStatePending,
		types.InstanceStateStopped,
		types.InstanceStateError,
	} {
		sg := NewShardGroup(context.Background(), "sg-1", "vol-1", 4<<20, 2, 1, 64,
			map[string]*ShardEndpoint{}, commonnet.IPFamilyUnspecified, false, make(chan interface{}, 1))
		sg.State = state

		err := sg.SnapshotDelete(nil, "snap-1")
		c.Assert(err, NotNil)
		c.Assert(grpcstatus.Code(err), Equals, grpccodes.FailedPrecondition)
		c.Assert(len(sg.UpdateCh), Equals, 0)
	}
}

// newExposedLocalShard returns a Running, exposed shard as Shard.Create leaves
// it, without contacting SPDK.
func newExposedLocalShard() *Shard {
	shard := NewShard("vol-a", 0, "disk-a", "lvs-uuid-a", testCachedSpecSize, commonnet.IPFamilyUnspecified, make(chan interface{}, 1))
	shard.UUID = "lvol-uuid-a"
	shard.IP = "10.0.0.1"
	shard.Port = 20001
	shard.State = types.InstanceStateRunning
	shard.IsExposed = true
	return shard
}

// mockShardExposeBdev replaces shardStopExposeBdev and shardStartExposeBdev
// with mocks. The mocks do not call SPDK. They record the NQN they are
// called with and return stopErr and startErr.
//
// Call the returned restore function at the end of the test to put the real
// functions back.
func mockShardExposeBdev(stopErr, startErr error) (stopped, started *[]string, restore func()) {
	origStop, origStart := shardStopExposeBdev, shardStartExposeBdev
	stopped, started = &[]string{}, &[]string{}
	shardStopExposeBdev = func(_ *spdkclient.Client, nqn string) error {
		*stopped = append(*stopped, nqn)
		return stopErr
	}
	shardStartExposeBdev = func(_ *spdkclient.Client, nqn, _, _, _, _ string) error {
		*started = append(*started, nqn)
		return startErr
	}
	return stopped, started, func() {
		shardStopExposeBdev, shardStartExposeBdev = origStop, origStart
	}
}

// Attaching a local shard stops exposing it over NVMe-oF and returns its lvol
// alias. Detaching it exposes it again. Repeating either call does not call
// SPDK a second time.
//
// The test passes a nil spdkClient on purpose. If the code took the remote
// path, the first SPDK call would panic on the nil client.
func (s *TestSuite) TestLocalShardUnexposedWhileAttached(c *C) {
	fmt.Println("Testing a local shard is not exposed while it is attached to the ShardGroup")

	stopped, started, restore := mockShardExposeBdev(nil, nil)
	defer restore()

	sg := NewShardGroup(context.Background(), "vol-a", "vol-a", testCachedSpecSize,
		2, 1, 64, map[string]*ShardEndpoint{}, commonnet.IPFamilyUnspecified, false, make(chan interface{}, 1))
	shard := newExposedLocalShard()
	endpoint := &ShardEndpoint{Address: "10.0.0.1:20001", SlotIndex: 0, LocalShard: shard}

	bdevName, err := sg.attachShardBaseBdev(nil, endpoint, maxRetries)
	c.Assert(err, IsNil)
	c.Assert(bdevName, Equals, "disk-a/shard-vol-a-0")
	c.Assert(shard.IsExposed, Equals, false)
	c.Assert(shard.State, Equals, types.InstanceState(types.InstanceStateRunning))
	c.Assert(*stopped, DeepEquals, []string{shard.Nqn})

	// A second attach finds the export already removed and does not ask
	// SPDK again.
	_, err = sg.attachShardBaseBdev(nil, endpoint, maxRetries)
	c.Assert(err, IsNil)
	c.Assert(*stopped, HasLen, 1)

	c.Assert(sg.detachShardBaseBdev(nil, endpoint), IsNil)
	c.Assert(shard.IsExposed, Equals, true)
	c.Assert(*started, DeepEquals, []string{shard.Nqn})

	// A second detach finds the export already restored.
	c.Assert(sg.detachShardBaseBdev(nil, endpoint), IsNil)
	c.Assert(*started, HasLen, 1)
}

// A failed stop or start must leave IsExposed matching what SPDK still has.
// A failed stop leaves the shard Running and exposed. A failed start moves
// the shard to Error, because it would otherwise look healthy while
// unreachable.
func (s *TestSuite) TestLocalShardExposeFailure(c *C) {
	fmt.Println("Testing a failed stop or start of a local shard expose")

	stopped, _, restore := mockShardExposeBdev(fmt.Errorf("stop failed"), fmt.Errorf("start failed"))
	defer restore()

	shard := newExposedLocalShard()
	_, _, err := shard.StopExposeForLocalAttach(nil, "10.0.0.1:20001")
	c.Assert(err, NotNil)
	c.Assert(shard.IsExposed, Equals, true)
	c.Assert(shard.State, Equals, types.InstanceState(types.InstanceStateRunning))

	shard.IsExposed = false
	c.Assert(shard.StartExposeAfterLocalDetach(nil), NotNil)
	c.Assert(shard.IsExposed, Equals, false)
	c.Assert(shard.State, Equals, types.InstanceState(types.InstanceStateError))
	c.Assert(shard.ErrorMsg, Not(Equals), "")
	// The stop is tried twice on failure, and the failed start removes the
	// subsystem it may have left behind.
	c.Assert(*stopped, DeepEquals, []string{shard.Nqn, shard.Nqn, shard.Nqn})
}

// A failed resize moves an exposed shard to Error, because its export is
// already stopped. A shard that a local ShardGroup uses directly still serves
// I/O, so it stays Running and Expand can be called again.
func (s *TestSuite) TestShardExpandFailure(c *C) {
	fmt.Println("Testing Shard.Expand keeps a directly used shard Running when the resize fails")

	_, _, restore := mockShardExposeBdev(nil, nil)
	defer restore()
	origResize := shardLvolResize
	defer func() { shardLvolResize = origResize }()

	newSize := 2 * testCachedSpecSize
	for _, exposed := range []bool{true, false} {
		comment := Commentf("exposed %v", exposed)
		shard := newExposedLocalShard()
		shard.IsExposed = exposed

		shardLvolResize = func(_ *spdkclient.Client, _ string, _ uint64) (bool, error) {
			return false, fmt.Errorf("resize failed")
		}
		c.Assert(shard.Expand(nil, newSize), ErrorMatches, ".*resize failed.*", comment)
		c.Assert(shard.IsExposed, Equals, false, comment)
		c.Assert(shard.SizeBytes, Equals, testCachedSpecSize, comment)
		if exposed {
			c.Assert(shard.State, Equals, types.InstanceState(types.InstanceStateError), comment)
			continue
		}
		c.Assert(shard.State, Equals, types.InstanceState(types.InstanceStateRunning), comment)

		shardLvolResize = func(_ *spdkclient.Client, _ string, _ uint64) (bool, error) { return true, nil }
		c.Assert(shard.Expand(nil, newSize), IsNil, comment)
		c.Assert(shard.SizeBytes, Equals, newSize, comment)
	}
}

// Only a Running shard at the requested address can be attached locally.
// Anything else stays exposed and is reported as not attachable with the
// reason, so the ShardGroup connects over NVMe-oF instead. Only a Running
// shard gets its export restored: a stopped or failed shard has no port to
// expose on.
func (s *TestSuite) TestLocalShardAttachRequiresRunningAtAddress(c *C) {
	fmt.Println("Testing only a Running local shard at the requested address can be attached directly and exposed again")

	stopped, started, restore := mockShardExposeBdev(nil, nil)
	defer restore()

	// Same name, but the request points to a replacement on another node.
	shard := newExposedLocalShard()
	_, notAttachable, err := shard.StopExposeForLocalAttach(nil, "10.0.0.2:20001")
	c.Assert(err, IsNil)
	c.Assert(notAttachable, Matches, ".*10.0.0.2:20001.*10.0.0.1:20001.*")
	c.Assert(shard.IsExposed, Equals, true)

	for _, state := range []types.InstanceState{
		types.InstanceStatePending,
		types.InstanceStateStopped,
		types.InstanceStateError,
		types.InstanceStateTerminating,
	} {
		shard := newExposedLocalShard()
		shard.State = state

		_, notAttachable, err := shard.StopExposeForLocalAttach(nil, "10.0.0.1:20001")
		c.Assert(err, IsNil, Commentf("state %v", state))
		c.Assert(notAttachable, Matches, ".*not running.*", Commentf("state %v", state))
		c.Assert(shard.IsExposed, Equals, true, Commentf("state %v", state))

		shard.IsExposed = false
		c.Assert(shard.StartExposeAfterLocalDetach(nil), IsNil, Commentf("state %v", state))
		c.Assert(shard.IsExposed, Equals, false, Commentf("state %v", state))
	}
	c.Assert(*stopped, HasLen, 0)
	c.Assert(*started, HasLen, 0)
}

// A local shard that cannot be attached directly is attached over NVMe-oF
// to the endpoint address, and the endpoint forgets the local shard. From
// then on detach and force-fail treat the slot as a remote slot. The shard
// itself is left exposed.
func (s *TestSuite) TestLocalShardAttachFallsBackToNVMeOF(c *C) {
	fmt.Println("Testing a local shard that cannot be attached directly is attached over NVMe-oF")

	stopped, _, restore := mockShardExposeBdev(nil, nil)
	defer restore()

	type connectCall struct{ controllerName, address string }
	connects := []connectCall{}
	origConnect := shardGroupConnectNVMfBdev
	shardGroupConnectNVMfBdev = func(_ *spdkclient.Client, controllerName, address string, _, _ int, _ int, _ time.Duration) (string, error) {
		connects = append(connects, connectCall{controllerName, address})
		return controllerName + "n1", nil
	}
	defer func() { shardGroupConnectNVMfBdev = origConnect }()

	sg := NewShardGroup(context.Background(), "vol-a", "vol-a", testCachedSpecSize,
		2, 1, 64, map[string]*ShardEndpoint{}, commonnet.IPFamilyUnspecified, false, make(chan interface{}, 1))

	shard := newExposedLocalShard()
	shard.State = types.InstanceStateStopped
	endpoint := &ShardEndpoint{Address: "10.0.0.1:20001", SlotIndex: 0, LocalShard: shard}

	bdevName, err := sg.attachShardBaseBdev(nil, endpoint, maxRetries)
	c.Assert(err, IsNil)
	c.Assert(bdevName, Equals, GetShardLvolName("vol-a", 0)+"n1")
	c.Assert(connects, DeepEquals, []connectCall{{GetShardLvolName("vol-a", 0), "10.0.0.1:20001"}})
	c.Assert(endpoint.LocalShard, IsNil)
	c.Assert(shard.IsExposed, Equals, true)
	c.Assert(*stopped, HasLen, 0)
}

// A stop of the export can fail part way, after the listener is gone. The
// attach calls it once more, so a transient failure does not leave the shard
// exposed in name only, and the local attach still goes ahead.
func (s *TestSuite) TestLocalShardAttachRetriesStopExpose(c *C) {
	fmt.Println("Testing a local shard attach retries a failed stop of the export once")

	origStop := shardStopExposeBdev
	stops := 0
	shardStopExposeBdev = func(_ *spdkclient.Client, _ string) error {
		stops++
		if stops == 1 {
			return fmt.Errorf("stop failed part way")
		}
		return nil
	}
	defer func() { shardStopExposeBdev = origStop }()

	sg := NewShardGroup(context.Background(), "vol-a", "vol-a", testCachedSpecSize,
		2, 1, 64, map[string]*ShardEndpoint{}, commonnet.IPFamilyUnspecified, false, make(chan interface{}, 1))
	shard := newExposedLocalShard()
	endpoint := &ShardEndpoint{Address: "10.0.0.1:20001", SlotIndex: 0, LocalShard: shard}

	bdevName, err := sg.attachShardBaseBdev(nil, endpoint, maxRetries)
	c.Assert(err, IsNil)
	c.Assert(bdevName, Equals, shard.Alias)
	c.Assert(stops, Equals, 2)
	c.Assert(shard.IsExposed, Equals, false)
	c.Assert(endpoint.LocalShard, Equals, shard)
}

// newRunningShardGroupWithSlot returns a Running ShardGroup whose only shard,
// vol-a-0, sits at slot 0 and uses endpoint.
func newRunningShardGroupWithSlot(endpoint *ShardEndpoint) *ShardGroup {
	sg := NewShardGroup(context.Background(), "vol-a", "vol-a", testCachedSpecSize,
		2, 1, 64, map[string]*ShardEndpoint{"vol-a-0": endpoint}, commonnet.IPFamilyUnspecified, false, make(chan interface{}, 1))
	sg.State = types.InstanceStateRunning
	return sg
}

// After a failed Create, the local shards are exposed again only when SPDK
// confirms that the EC bdev does not exist. A bdev that exists, or a query
// that gives no answer, keeps them unexposed, because a lost BdevEcCreate
// response can leave the bdev holding their lvols.
func (s *TestSuite) TestEcBdevMayExistAfterFailedCreate(c *C) {
	fmt.Println("Testing ecBdevMayExistNoLock decides whether a failed Create may expose the local shards again")

	noSuchDevice := jsonrpc.JSONClientError{ErrorDetail: &jsonrpc.ResponseError{Code: jsonrpc.RespErrorCodeNoSuchDevice}}
	for name, tc := range map[string]struct {
		bdevs    []spdktypes.BdevEcInfo
		err      error
		mayExist bool
	}{
		"no such device": {err: noSuchDevice, mayExist: false},
		"empty list":     {bdevs: []spdktypes.BdevEcInfo{}, mayExist: false},
		"bdev exists":    {bdevs: []spdktypes.BdevEcInfo{{}}, mayExist: true},
		"query failed":   {err: fmt.Errorf("rpc failed"), mayExist: true},
	} {
		orig := shardGroupGetEcBdevs
		shardGroupGetEcBdevs = func(_ *spdkclient.Client, _ string) ([]spdktypes.BdevEcInfo, error) { return tc.bdevs, tc.err }
		sg := newRunningShardGroupWithSlot(&ShardEndpoint{Address: "10.0.0.2:20001", SlotIndex: 0})
		c.Assert(sg.ecBdevMayExistNoLock(nil), Equals, tc.mayExist, Commentf("case %s", name))
		shardGroupGetEcBdevs = orig
	}
}

// slotReadFails makes the mock slot read of mockShardGroupReplaceSPDK fail.
const slotReadFails = "<slot read fails>"

// mockShardGroupReplaceSPDK replaces the SPDK calls ShardReplace makes with
// mocks that record their arguments. The replace mock returns replaceErr, or
// a REPLACING slot. After a failed replace, ShardReplace reads the slot; the
// mock reports slotBdevName as the base bdev the slot holds, or fails the
// read when slotBdevName is slotReadFails. Call the returned restore function
// at the end of the test to put the real functions back.
func mockShardGroupReplaceSPDK(replaceErr error, slotBdevName string) (connected, detached, replaced *[]string, restore func()) {
	origConnect, origDetach, origReplace, origGet := shardGroupConnectNVMfBdev, shardGroupDetachNvmeController, shardGroupReplaceEcBaseBdev, shardGroupGetEcBdevs
	connected, detached, replaced = &[]string{}, &[]string{}, &[]string{}
	shardGroupGetEcBdevs = func(_ *spdkclient.Client, _ string) ([]spdktypes.BdevEcInfo, error) {
		if slotBdevName == slotReadFails {
			return nil, fmt.Errorf("slot read failed")
		}
		return []spdktypes.BdevEcInfo{{BaseBdevs: []spdktypes.EcBaseBdev{{Slot: 0, Name: slotBdevName, State: spdktypes.BdevEcSlotStateFailed}}}}, nil
	}
	shardGroupConnectNVMfBdev = func(_ *spdkclient.Client, controllerName, address string, _, _ int, _ int, _ time.Duration) (string, error) {
		*connected = append(*connected, controllerName+"@"+address)
		return controllerName + "n1", nil
	}
	shardGroupDetachNvmeController = func(_ *spdkclient.Client, name string) error {
		*detached = append(*detached, name)
		return nil
	}
	shardGroupReplaceEcBaseBdev = func(_ *spdkclient.Client, _ string, slot uint32, newBdevName string) (spdktypes.BdevEcReplaceBaseBdevResponse, error) {
		*replaced = append(*replaced, fmt.Sprintf("%d:%s", slot, newBdevName))
		if replaceErr != nil {
			return spdktypes.BdevEcReplaceBaseBdevResponse{}, replaceErr
		}
		return spdktypes.BdevEcReplaceBaseBdevResponse{Slot: slot, NewBdevName: newBdevName, State: spdktypes.BdevEcSlotStateReplacing}, nil
	}
	return connected, detached, replaced, func() {
		shardGroupConnectNVMfBdev, shardGroupDetachNvmeController, shardGroupReplaceEcBaseBdev, shardGroupGetEcBdevs = origConnect, origDetach, origReplace, origGet
	}
}

// newAttachedLocalShard returns a Running local shard as attachShardBaseBdev
// leaves it: not exposed, because bdev_ec holds its lvol.
func newAttachedLocalShard() *Shard {
	shard := newExposedLocalShard()
	shard.IsExposed = false
	return shard
}

// ShardReplace attaches the replacement the way Create does: a local shard
// is unexposed and used directly, a remote shard is connected over NVMe-oF.
// The old shard is released the other way around: a remote controller is
// detached, and a local shard is exposed again, because bdev_ec no longer
// holds it. sg.Shards records the shard the slot uses afterwards.
func (s *TestSuite) TestShardReplaceSwitchesBetweenLocalAndRemote(c *C) {
	fmt.Println("Testing ShardReplace moves a slot between a local and a remote shard")

	_, _, restoreExpose := mockShardExposeBdev(nil, nil)
	defer restoreExpose()
	connected, detached, replaced, restore := mockShardGroupReplaceSPDK(nil, "")
	defer restore()

	controllerName := GetShardLvolName("vol-a", 0)
	localAddress, remoteAddress := "10.0.0.1:20001", "10.0.0.2:20001"

	// Remote slot replaced by a local shard.
	local := newExposedLocalShard()
	sg := newRunningShardGroupWithSlot(&ShardEndpoint{Address: remoteAddress, SlotIndex: 0})
	state, err := sg.ShardReplace(nil, "vol-a-0", localAddress, local)
	c.Assert(err, IsNil)
	c.Assert(state, Equals, string(spdktypes.BdevEcSlotStateReplacing))
	c.Assert(*detached, DeepEquals, []string{controllerName})
	c.Assert(*connected, HasLen, 0)
	c.Assert(*replaced, DeepEquals, []string{"0:" + local.Alias})
	c.Assert(local.IsExposed, Equals, false)
	c.Assert(sg.Shards["vol-a-0"].LocalShard, Equals, local)
	c.Assert(sg.Shards["vol-a-0"].Address, Equals, localAddress)

	// Local slot replaced by a remote shard.
	*connected, *detached, *replaced = nil, nil, nil
	local = newAttachedLocalShard()
	sg = newRunningShardGroupWithSlot(&ShardEndpoint{Address: localAddress, SlotIndex: 0, LocalShard: local})
	state, err = sg.ShardReplace(nil, "vol-a-0", remoteAddress, nil)
	c.Assert(err, IsNil)
	c.Assert(state, Equals, string(spdktypes.BdevEcSlotStateReplacing))
	c.Assert(*detached, HasLen, 0)
	c.Assert(*connected, DeepEquals, []string{controllerName + "@" + remoteAddress})
	c.Assert(*replaced, DeepEquals, []string{"0:" + controllerName + "n1"})
	c.Assert(local.IsExposed, Equals, true)
	c.Assert(sg.Shards["vol-a-0"].LocalShard, IsNil)
	c.Assert(sg.Shards["vol-a-0"].Address, Equals, remoteAddress)
}

// A slot can be replaced by the local shard it already uses. The shard stays
// unexposed: on success bdev_ec uses it again, and on failure bdev_ec may
// still have it open.
func (s *TestSuite) TestShardReplaceWithSameLocalShardKeepsItUnexposed(c *C) {
	fmt.Println("Testing ShardReplace with the local shard a slot already uses leaves it unexposed")

	for _, replaceErr := range []error{nil, fmt.Errorf("replace failed")} {
		_, started, restoreExpose := mockShardExposeBdev(nil, nil)
		_, _, replaced, restore := mockShardGroupReplaceSPDK(replaceErr, "<failed>")

		local := newAttachedLocalShard()
		sg := newRunningShardGroupWithSlot(&ShardEndpoint{Address: "10.0.0.1:20001", SlotIndex: 0, LocalShard: local})
		_, err := sg.ShardReplace(nil, "vol-a-0", "10.0.0.1:20001", local)

		c.Assert(err == nil, Equals, replaceErr == nil, Commentf("replaceErr %v", replaceErr))
		c.Assert(*replaced, DeepEquals, []string{"0:" + local.Alias}, Commentf("replaceErr %v", replaceErr))
		c.Assert(local.IsExposed, Equals, false, Commentf("replaceErr %v", replaceErr))
		c.Assert(*started, HasLen, 0, Commentf("replaceErr %v", replaceErr))
		c.Assert(sg.Shards["vol-a-0"].LocalShard, Equals, local, Commentf("replaceErr %v", replaceErr))
		restore()
		restoreExpose()
	}
}

// When bdev_ec rejects the replacement, the slot keeps the shard it had. A
// new local shard that was unexposed for the attach is exposed again, and
// sg.Shards is not changed.
func (s *TestSuite) TestShardReplaceFailureExposesUnusedLocalShardAgain(c *C) {
	fmt.Println("Testing a failed ShardReplace exposes the unused new local shard again and keeps the slot record")

	stopped, started, restoreExpose := mockShardExposeBdev(nil, nil)
	defer restoreExpose()
	_, detached, _, restore := mockShardGroupReplaceSPDK(fmt.Errorf("replace failed"), "<failed>")
	defer restore()

	local := newExposedLocalShard()
	remoteAddress := "10.0.0.2:20001"
	sg := newRunningShardGroupWithSlot(&ShardEndpoint{Address: remoteAddress, SlotIndex: 0})
	_, err := sg.ShardReplace(nil, "vol-a-0", "10.0.0.1:20001", local)

	c.Assert(err, ErrorMatches, ".*replace failed.*")
	c.Assert(*detached, DeepEquals, []string{GetShardLvolName("vol-a", 0)})
	c.Assert(*stopped, DeepEquals, []string{local.Nqn})
	c.Assert(*started, DeepEquals, []string{local.Nqn})
	c.Assert(local.IsExposed, Equals, true)
	c.Assert(sg.Shards["vol-a-0"].LocalShard, IsNil)
	c.Assert(sg.Shards["vol-a-0"].Address, Equals, remoteAddress)
}

// fakeEcSlots stands in for bdev_ec in ForceFailShard tests. It records the
// SPDK calls ForceFailShard makes and lets a test script what the slot looks
// like on each read, so the CleanupPending transition can be driven without
// a real bdev_ec.
type fakeEcSlots struct {
	reads     []spdktypes.EcBaseBdev // returned by successive reads; the last one repeats
	readCount int
	failed    []uint32 // slots passed to bdev_ec_fail_base_bdev
	detached  []string // controllers passed to bdev_nvme_detach_controller
	failErr   error
}

// mockForceFailSPDK replaces the SPDK calls ForceFailShard makes with f.
// Call the returned restore function at the end of the test to put the real
// functions back.
func mockForceFailSPDK(f *fakeEcSlots) (restore func()) {
	origGet, origFail, origDetach := shardGroupGetEcBdevs, shardGroupFailEcBaseBdev, shardGroupDetachNvmeController
	shardGroupGetEcBdevs = func(_ *spdkclient.Client, _ string) ([]spdktypes.BdevEcInfo, error) {
		i := f.readCount
		if i >= len(f.reads) {
			i = len(f.reads) - 1
		}
		f.readCount++
		return []spdktypes.BdevEcInfo{{BaseBdevs: []spdktypes.EcBaseBdev{f.reads[i]}}}, nil
	}
	shardGroupFailEcBaseBdev = func(_ *spdkclient.Client, _ string, slot uint32) error {
		f.failed = append(f.failed, slot)
		return f.failErr
	}
	shardGroupDetachNvmeController = func(_ *spdkclient.Client, name string) error {
		f.detached = append(f.detached, name)
		return nil
	}
	return func() {
		shardGroupGetEcBdevs, shardGroupFailEcBaseBdev, shardGroupDetachNvmeController = origGet, origFail, origDetach
	}
}

// A local shard has no NVMe controller to detach, so ForceFailShard asks
// bdev_ec to fail the slot directly. It returns only after bdev_ec has
// released the base bdev (CleanupPending=false); a ShardReplace before that
// gets EBUSY.
func (s *TestSuite) TestForceFailLocalShardWaitsForCleanup(c *C) {
	fmt.Println("Testing ForceFailShard fails a local slot through bdev_ec and waits for cleanup")

	f := &fakeEcSlots{reads: []spdktypes.EcBaseBdev{
		{Slot: 0, State: spdktypes.BdevEcSlotStateNormal},
		{Slot: 0, State: spdktypes.BdevEcSlotStateFailed, CleanupPending: true},
		{Slot: 0, State: spdktypes.BdevEcSlotStateFailed, CleanupPending: false},
	}}
	restore := mockForceFailSPDK(f)
	defer restore()

	sg := newRunningShardGroupWithSlot(&ShardEndpoint{Address: "10.0.0.1:20001", SlotIndex: 0, LocalShard: newExposedLocalShard()})
	state, err := sg.ForceFailShard(nil, "vol-a-0")
	c.Assert(err, IsNil)
	c.Assert(state, Equals, string(spdktypes.BdevEcSlotStateFailed))
	c.Assert(f.failed, DeepEquals, []uint32{0})
	c.Assert(f.detached, HasLen, 0)
	c.Assert(f.readCount, Equals, 3)
}

// A remote shard is still failed by detaching its NVMe controller.
func (s *TestSuite) TestForceFailRemoteShardDetachesController(c *C) {
	fmt.Println("Testing ForceFailShard detaches the NVMe controller of a remote slot")

	f := &fakeEcSlots{reads: []spdktypes.EcBaseBdev{
		{Slot: 0, State: spdktypes.BdevEcSlotStateNormal},
		{Slot: 0, State: spdktypes.BdevEcSlotStateFailed},
	}}
	restore := mockForceFailSPDK(f)
	defer restore()

	sg := newRunningShardGroupWithSlot(&ShardEndpoint{Address: "10.0.0.2:20001", SlotIndex: 0})
	_, err := sg.ForceFailShard(nil, "vol-a-0")
	c.Assert(err, IsNil)
	c.Assert(f.failed, HasLen, 0)
	c.Assert(f.detached, DeepEquals, []string{GetShardLvolName("vol-a", 0)})
}

// Calling ForceFailShard again on the same slot is safe. If the slot is
// already FAILED, the call does nothing except wait for bdev_ec to release
// the old base bdev, if that is still in progress. If the slot is
// REPLACING, the call is refused so the rebuild in flight is not lost.
func (s *TestSuite) TestForceFailShardRetrySemantics(c *C) {
	fmt.Println("Testing ForceFailShard on an already FAILED or REPLACING slot")

	endpoint := &ShardEndpoint{Address: "10.0.0.1:20001", SlotIndex: 0, LocalShard: newExposedLocalShard()}

	f := &fakeEcSlots{reads: []spdktypes.EcBaseBdev{{Slot: 0, State: spdktypes.BdevEcSlotStateFailed}}}
	restore := mockForceFailSPDK(f)
	state, err := newRunningShardGroupWithSlot(endpoint).ForceFailShard(nil, "vol-a-0")
	restore()
	c.Assert(err, IsNil)
	c.Assert(state, Equals, string(spdktypes.BdevEcSlotStateFailed))
	c.Assert(f.failed, HasLen, 0)
	c.Assert(f.readCount, Equals, 1)

	f = &fakeEcSlots{reads: []spdktypes.EcBaseBdev{
		{Slot: 0, State: spdktypes.BdevEcSlotStateFailed, CleanupPending: true},
		{Slot: 0, State: spdktypes.BdevEcSlotStateFailed},
	}}
	restore = mockForceFailSPDK(f)
	_, err = newRunningShardGroupWithSlot(endpoint).ForceFailShard(nil, "vol-a-0")
	restore()
	c.Assert(err, IsNil)
	c.Assert(f.failed, HasLen, 0)
	c.Assert(f.readCount, Equals, 2)

	f = &fakeEcSlots{reads: []spdktypes.EcBaseBdev{{Slot: 0, State: spdktypes.BdevEcSlotStateReplacing}}}
	restore = mockForceFailSPDK(f)
	_, err = newRunningShardGroupWithSlot(endpoint).ForceFailShard(nil, "vol-a-0")
	restore()
	c.Assert(grpcstatus.Code(err), Equals, grpccodes.FailedPrecondition)
	c.Assert(f.failed, HasLen, 0)
}

// A failure from bdev_ec_fail_base_bdev is returned as is. The slot is not
// polled, so a transient RPC error does not burn the poll budget.
func (s *TestSuite) TestForceFailLocalShardRPCError(c *C) {
	fmt.Println("Testing ForceFailShard returns a bdev_ec_fail_base_bdev error")

	f := &fakeEcSlots{
		reads:   []spdktypes.EcBaseBdev{{Slot: 0, State: spdktypes.BdevEcSlotStateNormal}},
		failErr: fmt.Errorf("fail base bdev failed"),
	}
	restore := mockForceFailSPDK(f)
	defer restore()

	sg := newRunningShardGroupWithSlot(&ShardEndpoint{Address: "10.0.0.1:20001", SlotIndex: 0, LocalShard: newExposedLocalShard()})
	_, err := sg.ForceFailShard(nil, "vol-a-0")
	c.Assert(err, ErrorMatches, ".*fail base bdev failed.*")
	c.Assert(f.readCount, Equals, 1)
}

// When bdev_ec rejects a remote replacement, the NVMe-oF controller that was
// connected for it is detached again. The slot record still names the local
// shard, so nothing else would detach that controller later.
func (s *TestSuite) TestShardReplaceFailureDetachesUnusedRemoteShard(c *C) {
	fmt.Println("Testing a failed ShardReplace detaches the unused remote replacement")

	_, started, restoreExpose := mockShardExposeBdev(nil, nil)
	defer restoreExpose()
	connected, detached, _, restore := mockShardGroupReplaceSPDK(fmt.Errorf("replace failed"), "<failed>")
	defer restore()

	controllerName := GetShardLvolName("vol-a", 0)
	local := newAttachedLocalShard()
	sg := newRunningShardGroupWithSlot(&ShardEndpoint{Address: "10.0.0.1:20001", SlotIndex: 0, LocalShard: local})
	_, err := sg.ShardReplace(nil, "vol-a-0", "10.0.0.2:20001", nil)

	c.Assert(err, ErrorMatches, ".*replace failed.*")
	c.Assert(*connected, DeepEquals, []string{controllerName + "@10.0.0.2:20001"})
	c.Assert(*detached, DeepEquals, []string{controllerName})
	// The old local shard still backs the slot, so it stays unexposed.
	c.Assert(local.IsExposed, Equals, false)
	c.Assert(*started, HasLen, 0)
	c.Assert(sg.Shards["vol-a-0"].LocalShard, Equals, local)
}

// A replace RPC can fail after bdev_ec took the new base bdev, for example
// when the response is lost. ShardReplace reads the slot and, if it holds
// the new base bdev, finishes as on success: the slot record is updated and
// the old local shard is exposed again.
func (s *TestSuite) TestShardReplaceErrorAfterSlotTookNewBdevFinishes(c *C) {
	fmt.Println("Testing ShardReplace finishes when the slot holds the new base bdev despite a replace error")

	_, started, restoreExpose := mockShardExposeBdev(nil, nil)
	defer restoreExpose()
	controllerName := GetShardLvolName("vol-a", 0)
	_, detached, _, restore := mockShardGroupReplaceSPDK(fmt.Errorf("response lost"), controllerName+"n1")
	defer restore()

	local := newAttachedLocalShard()
	sg := newRunningShardGroupWithSlot(&ShardEndpoint{Address: "10.0.0.1:20001", SlotIndex: 0, LocalShard: local})
	state, err := sg.ShardReplace(nil, "vol-a-0", "10.0.0.2:20001", nil)

	c.Assert(err, IsNil)
	c.Assert(state, Equals, string(spdktypes.BdevEcSlotStateFailed))
	c.Assert(*detached, HasLen, 0)
	c.Assert(local.IsExposed, Equals, true)
	c.Assert(*started, DeepEquals, []string{local.Nqn})
	c.Assert(sg.Shards["vol-a-0"].LocalShard, IsNil)
	c.Assert(sg.Shards["vol-a-0"].Address, Equals, "10.0.0.2:20001")
}

// bdev_ec names a local base bdev by the lvol UUID, not by the alias the
// attach returned. A local replacement whose replace response was lost is
// recognised by that UUID and finishes as on success.
func (s *TestSuite) TestShardReplaceErrorAfterSlotTookNewLocalShardFinishes(c *C) {
	fmt.Println("Testing ShardReplace finishes when the slot holds the new local shard's lvol UUID despite a replace error")

	stopped, started, restoreExpose := mockShardExposeBdev(nil, nil)
	defer restoreExpose()
	local := newExposedLocalShard()
	_, detached, _, restore := mockShardGroupReplaceSPDK(fmt.Errorf("response lost"), local.UUID)
	defer restore()

	remoteAddress := "10.0.0.2:20001"
	sg := newRunningShardGroupWithSlot(&ShardEndpoint{Address: remoteAddress, SlotIndex: 0})
	state, err := sg.ShardReplace(nil, "vol-a-0", "10.0.0.1:20001", local)

	c.Assert(err, IsNil)
	c.Assert(state, Equals, string(spdktypes.BdevEcSlotStateFailed))
	c.Assert(*detached, DeepEquals, []string{GetShardLvolName("vol-a", 0)})
	c.Assert(*stopped, DeepEquals, []string{local.Nqn})
	c.Assert(*started, HasLen, 0)
	c.Assert(local.IsExposed, Equals, false)
	c.Assert(sg.Shards["vol-a-0"].LocalShard, Equals, local)
	c.Assert(sg.Shards["vol-a-0"].Address, Equals, "10.0.0.1:20001")
}

// When neither the replace nor the slot read gives an answer, the replacement
// is released anyway: the manager deletes a replacement shard after any
// replace error, so keeping it attached would only leak it.
func (s *TestSuite) TestShardReplaceReleasesReplacementWhenSlotReadFails(c *C) {
	fmt.Println("Testing a failed ShardReplace releases the replacement when the slot cannot be read")

	controllerName := GetShardLvolName("vol-a", 0)

	// Remote replacement: its controller is detached.
	_, _, restoreExpose := mockShardExposeBdev(nil, nil)
	_, detached, _, restore := mockShardGroupReplaceSPDK(fmt.Errorf("replace failed"), slotReadFails)
	local := newAttachedLocalShard()
	sg := newRunningShardGroupWithSlot(&ShardEndpoint{Address: "10.0.0.1:20001", SlotIndex: 0, LocalShard: local})
	_, err := sg.ShardReplace(nil, "vol-a-0", "10.0.0.2:20001", nil)
	c.Assert(err, ErrorMatches, ".*replace failed.*")
	c.Assert(*detached, DeepEquals, []string{controllerName})
	c.Assert(local.IsExposed, Equals, false)
	c.Assert(sg.Shards["vol-a-0"].LocalShard, Equals, local)
	restore()
	restoreExpose()

	// Local replacement: it is exposed again.
	_, started, restoreExpose := mockShardExposeBdev(nil, nil)
	defer restoreExpose()
	_, _, _, restore = mockShardGroupReplaceSPDK(fmt.Errorf("replace failed"), slotReadFails)
	defer restore()
	local = newExposedLocalShard()
	sg = newRunningShardGroupWithSlot(&ShardEndpoint{Address: "10.0.0.2:20001", SlotIndex: 0})
	_, err = sg.ShardReplace(nil, "vol-a-0", "10.0.0.1:20001", local)
	c.Assert(err, ErrorMatches, ".*replace failed.*")
	c.Assert(*started, DeepEquals, []string{local.Nqn})
	c.Assert(local.IsExposed, Equals, true)
	c.Assert(sg.Shards["vol-a-0"].LocalShard, IsNil)
	c.Assert(sg.Shards["vol-a-0"].Address, Equals, "10.0.0.2:20001")
}

// newExposedLocalShardGroup returns a Running ShardGroup with an exposed head
// lvol, as ShardGroup.Create leaves it, without contacting SPDK.
func newExposedLocalShardGroup() *ShardGroup {
	sg := NewShardGroup(context.Background(), "vol-a", "vol-a", testCachedSpecSize,
		2, 1, 64, map[string]*ShardEndpoint{}, commonnet.IPFamilyUnspecified, false, make(chan interface{}, 1))
	sg.HeadLvolUUID = "head-uuid-a"
	sg.IP = "10.0.0.1"
	sg.Port = 20002
	sg.State = types.InstanceStateRunning
	sg.IsExposed = true
	return sg
}

// mockShardGroupExposeBdev replaces shardGroupStopExposeBdev and
// shardGroupStartExposeBdev with mocks. The mocks do not call SPDK. They
// record the NQN they are called with and return stopErr and startErr.
//
// Call the returned restore function at the end of the test to put the real
// functions back.
func mockShardGroupExposeBdev(stopErr, startErr error) (stopped, started *[]string, restore func()) {
	origStop, origStart := shardGroupStopExposeBdev, shardGroupStartExposeBdev
	stopped, started = &[]string{}, &[]string{}
	shardGroupStopExposeBdev = func(_ *spdkclient.Client, nqn string) error {
		*stopped = append(*stopped, nqn)
		return stopErr
	}
	shardGroupStartExposeBdev = func(_ *spdkclient.Client, nqn, _, _, _, _ string) error {
		*started = append(*started, nqn)
		return startErr
	}
	return stopped, started, func() {
		shardGroupStopExposeBdev, shardGroupStartExposeBdev = origStop, origStart
	}
}

// Attaching a local engine stops exposing the head lvol and returns its
// alias. The ShardGroup stays Running and keeps its port and NQN, because the
// manager needs them to start the engine. Detaching the engine exposes the
// head lvol again. Repeating either call does not call SPDK a second time.
func (s *TestSuite) TestLocalHeadLvolUnexposedWhileEngineAttached(c *C) {
	fmt.Println("Testing a local head lvol is not exposed while an engine uses it directly")

	stopped, started, restore := mockShardGroupExposeBdev(nil, nil)
	defer restore()

	sg := newExposedLocalShardGroup()
	nqn, port := sg.Nqn, sg.Port

	headAlias, notAttachable, err := sg.StopExposeForLocalAttach(nil, "10.0.0.1:20002")
	c.Assert(err, IsNil)
	c.Assert(notAttachable, Equals, "")
	c.Assert(headAlias, Not(Equals), "")
	c.Assert(headAlias, Equals, sg.HeadAlias)
	c.Assert(sg.IsExposed, Equals, false)
	c.Assert(sg.State, Equals, types.InstanceState(types.InstanceStateRunning))
	c.Assert(sg.Nqn, Equals, nqn)
	c.Assert(sg.Port, Equals, port)
	c.Assert(*stopped, DeepEquals, []string{nqn})

	_, _, err = sg.StopExposeForLocalAttach(nil, "10.0.0.1:20002")
	c.Assert(err, IsNil)
	c.Assert(*stopped, HasLen, 1)

	c.Assert(sg.StartExposeAfterLocalDetach(nil), IsNil)
	c.Assert(sg.IsExposed, Equals, true)
	c.Assert(*started, DeepEquals, []string{nqn})

	c.Assert(sg.StartExposeAfterLocalDetach(nil), IsNil)
	c.Assert(*started, HasLen, 1)
}

// A failed stop leaves the head lvol exposed. A failed start leaves the
// ShardGroup Running and unexposed, and removes the subsystem that the failed
// expose may have left behind. The ShardGroup must not move to Error, because
// the manager never recreates a ShardGroup in Error.
func (s *TestSuite) TestLocalHeadLvolExposeFailure(c *C) {
	fmt.Println("Testing a failed stop or start of a local head lvol expose")

	_, _, restore := mockShardGroupExposeBdev(fmt.Errorf("stop failed"), nil)
	sg := newExposedLocalShardGroup()
	_, _, err := sg.StopExposeForLocalAttach(nil, "10.0.0.1:20002")
	restore()
	c.Assert(err, NotNil)
	c.Assert(sg.IsExposed, Equals, true)
	c.Assert(sg.State, Equals, types.InstanceState(types.InstanceStateRunning))

	stopped, _, restore := mockShardGroupExposeBdev(nil, fmt.Errorf("start failed"))
	defer restore()
	sg.IsExposed = false
	c.Assert(sg.StartExposeAfterLocalDetach(nil), NotNil)
	c.Assert(sg.IsExposed, Equals, false)
	c.Assert(sg.exposePending, Equals, true)
	c.Assert(sg.State, Equals, types.InstanceState(types.InstanceStateRunning))
	c.Assert(*stopped, DeepEquals, []string{sg.Nqn})
}

// A stop of the export can fail part way, after the listener is gone. The
// attach calls it once more, so a transient failure does not leave the head
// lvol exposed in name only, and the engine can still take it directly.
func (s *TestSuite) TestLocalHeadLvolAttachRetriesStopExpose(c *C) {
	fmt.Println("Testing a local head lvol attach retries a failed stop of the export once")

	origStop := shardGroupStopExposeBdev
	stops := 0
	shardGroupStopExposeBdev = func(_ *spdkclient.Client, _ string) error {
		stops++
		if stops == 1 {
			return fmt.Errorf("stop failed part way")
		}
		return nil
	}
	defer func() { shardGroupStopExposeBdev = origStop }()

	sg := newExposedLocalShardGroup()
	headAlias, notAttachable, err := sg.StopExposeForLocalAttach(nil, "10.0.0.1:20002")
	c.Assert(err, IsNil)
	c.Assert(notAttachable, Equals, "")
	c.Assert(headAlias, Equals, sg.HeadAlias)
	c.Assert(stops, Equals, 2)
	c.Assert(sg.IsExposed, Equals, false)
}

// mockShardGroupSyncSPDK replaces the SPDK reads Sync makes. The subsystem
// map lists the ShardGroup's subsystem at its port when exposed is true, and
// the lvol map holds only the head lvol. Call the returned restore function
// at the end of the test to put the real functions back.
func mockShardGroupSyncSPDK(sg *ShardGroup, exposed *bool) (restore func()) {
	origSubsystems, origLvols := shardGroupGetNvmfSubsystemMap, shardGroupGetBdevLvolMapWithFilter
	shardGroupGetNvmfSubsystemMap = func(_ *spdkclient.Client) (map[string]*spdktypes.NvmfSubsystem, error) {
		if !*exposed {
			return map[string]*spdktypes.NvmfSubsystem{}, nil
		}
		return map[string]*spdktypes.NvmfSubsystem{sg.Nqn: {
			Nqn:             sg.Nqn,
			ListenAddresses: []spdktypes.NvmfSubsystemListenAddress{{Trtype: spdktypes.NvmeTransportTypeTCP, Traddr: sg.IP, Trsvcid: fmt.Sprintf("%d", sg.Port)}},
		}}, nil
	}
	shardGroupGetBdevLvolMapWithFilter = func(_ *spdkclient.Client, _ func(*spdktypes.BdevInfo) bool) (map[string]*spdktypes.BdevInfo, error) {
		return map[string]*spdktypes.BdevInfo{sg.HeadLvolName: {
			BdevInfoBasic:  spdktypes.BdevInfoBasic{Name: sg.HeadLvolUUID, Aliases: []string{sg.HeadAlias}, BlockSize: 512, NumBlocks: sg.SpecSize / 512},
			DriverSpecific: &spdktypes.BdevDriverSpecific{Lvol: &spdktypes.BdevDriverSpecificLvol{LvolStoreUUID: sg.LvsUUID}},
		}}, nil
	}
	return func() { shardGroupGetNvmfSubsystemMap, shardGroupGetBdevLvolMapWithFilter = origSubsystems, origLvols }
}

// When both attempts to stop the export fail, the listener may or may not be
// gone. Sync exposes the head lvol again if it is gone, and leaves the export
// alone if it is still there, because an engine may be connected through it.
// In neither case does the ShardGroup move to Error.
func (s *TestSuite) TestSyncRepairsExportAfterFailedLocalAttach(c *C) {
	fmt.Println("Testing Sync repairs the head lvol export after both attempts to stop it failed")

	for _, listenerGone := range []bool{true, false} {
		comment := Commentf("listenerGone %v", listenerGone)
		sg := newExposedLocalShardGroup()
		sg.ClusterSize = 4 << 20
		exposed := !listenerGone
		restoreSync := mockShardGroupSyncSPDK(sg, &exposed)

		stopped, _, restore := mockShardGroupExposeBdev(fmt.Errorf("stop failed"), nil)
		_, _, err := sg.StopExposeForLocalAttach(nil, "10.0.0.1:20002")
		restore()
		c.Assert(err, NotNil, comment)
		c.Assert(*stopped, HasLen, 2, comment)
		c.Assert(sg.IsExposed, Equals, true, comment)
		c.Assert(sg.exposePending, Equals, true, comment)

		_, started, restore := mockShardGroupExposeBdev(nil, nil)
		c.Assert(sg.Sync(nil), IsNil, comment)
		c.Assert(sg.State, Equals, types.InstanceState(types.InstanceStateRunning), comment)
		c.Assert(sg.IsExposed, Equals, !listenerGone, comment)
		c.Assert(sg.exposePending, Equals, listenerGone, comment)

		exposed = true
		c.Assert(sg.Sync(nil), IsNil, comment)
		restore()
		restoreSync()
		c.Assert(sg.State, Equals, types.InstanceState(types.InstanceStateRunning), comment)
		c.Assert(sg.IsExposed, Equals, true, comment)
		c.Assert(sg.exposePending, Equals, false, comment)
		if listenerGone {
			c.Assert(*started, DeepEquals, []string{sg.Nqn}, comment)
		} else {
			c.Assert(*started, HasLen, 0, comment)
		}
	}
}

// Without a failed stop before it, a missing listener is a real mismatch and
// still moves the ShardGroup to Error.
func (s *TestSuite) TestSyncFailsOnUnexpectedMissingExport(c *C) {
	fmt.Println("Testing Sync moves a ShardGroup with an unexpectedly missing export to Error")

	sg := newExposedLocalShardGroup()
	exposed := false
	defer mockShardGroupSyncSPDK(sg, &exposed)()
	c.Assert(sg.Sync(nil), NotNil)
	c.Assert(sg.State, Equals, types.InstanceState(types.InstanceStateError))
}

// While an expose is pending, a half-removed export can still hold the head
// lvol. A local attach stops it first, even though the head lvol is recorded
// as unexposed.
func (s *TestSuite) TestLocalHeadLvolAttachStopsHalfRemovedExport(c *C) {
	fmt.Println("Testing a local head lvol attach stops the export while an expose is pending")

	stopped, _, restore := mockShardGroupExposeBdev(nil, nil)
	defer restore()
	sg := newExposedLocalShardGroup()
	sg.IsExposed = false
	sg.exposePending = true

	headAlias, notAttachable, err := sg.StopExposeForLocalAttach(nil, "10.0.0.1:20002")
	c.Assert(err, IsNil)
	c.Assert(notAttachable, Equals, "")
	c.Assert(headAlias, Equals, sg.HeadAlias)
	c.Assert(*stopped, DeepEquals, []string{sg.Nqn})
	c.Assert(sg.IsExposed, Equals, false)
	c.Assert(sg.exposePending, Equals, false)
}

// An expose whose reply was lost can leave a listener behind while the head
// lvol is recorded as unexposed. While the expose is pending, Sync keeps
// retrying instead of moving the ShardGroup to Error.
func (s *TestSuite) TestSyncToleratesLeftoverListenerWhileExposePending(c *C) {
	fmt.Println("Testing Sync keeps the ShardGroup Running when a pending expose left a listener behind")

	sg := newExposedLocalShardGroup()
	sg.ClusterSize = 4 << 20
	sg.IsExposed = false
	sg.exposePending = true
	exposed := true
	defer mockShardGroupSyncSPDK(sg, &exposed)()

	_, _, restore := mockShardGroupExposeBdev(fmt.Errorf("stop failed"), fmt.Errorf("start failed"))
	c.Assert(sg.Sync(nil), IsNil)
	restore()
	c.Assert(sg.State, Equals, types.InstanceState(types.InstanceStateRunning))
	c.Assert(sg.exposePending, Equals, true)

	// Without a pending expose, the same listener is a real mismatch.
	sg.exposePending = false
	c.Assert(sg.Sync(nil), NotNil)
	c.Assert(sg.State, Equals, types.InstanceState(types.InstanceStateError))
}

// Delete stops the export while an expose is pending, even though the head
// lvol is recorded as unexposed. The mocked stop fails, so Delete returns
// before it calls SPDK.
func (s *TestSuite) TestDeleteStopsHalfRemovedExport(c *C) {
	fmt.Println("Testing ShardGroup.Delete stops the export while an expose is pending")

	stopped, _, restore := mockShardGroupExposeBdev(fmt.Errorf("stop failed"), nil)
	defer restore()
	sg := newExposedLocalShardGroup()
	sg.IsExposed = false
	sg.exposePending = true
	c.Assert(sg.Delete(nil, false, nil), ErrorMatches, ".*stop failed.*")
	c.Assert(*stopped, DeepEquals, []string{sg.Nqn})
	c.Assert(sg.exposePending, Equals, true)
}

// A head lvol whose expose failed after a local engine released it is
// exposed again by Sync. Until that succeeds, the ShardGroup stays Running
// and unexposed and Sync reports no error. A local engine that takes the
// head lvol in the meantime cancels the retry.
func (s *TestSuite) TestSyncRetriesExposeAfterFailedLocalDetach(c *C) {
	fmt.Println("Testing Sync exposes the head lvol again after a failed expose on local detach")

	sg := newExposedLocalShardGroup()
	sg.ClusterSize = 4 << 20
	sg.IsExposed = false
	sg.exposePending = true
	exposed := false
	restoreSync := mockShardGroupSyncSPDK(sg, &exposed)
	defer restoreSync()

	// The expose keeps failing: Sync leaves the ShardGroup Running and
	// unexposed, and keeps the retry pending.
	_, started, restore := mockShardGroupExposeBdev(nil, fmt.Errorf("start failed"))
	c.Assert(sg.Sync(nil), IsNil)
	c.Assert(*started, DeepEquals, []string{sg.Nqn})
	c.Assert(sg.IsExposed, Equals, false)
	c.Assert(sg.exposePending, Equals, true)
	c.Assert(sg.State, Equals, types.InstanceState(types.InstanceStateRunning))
	restore()

	// The expose succeeds: the head lvol is exposed and the retry is done.
	_, started, restore = mockShardGroupExposeBdev(nil, nil)
	exposed = true
	c.Assert(sg.Sync(nil), IsNil)
	c.Assert(*started, DeepEquals, []string{sg.Nqn})
	c.Assert(sg.IsExposed, Equals, true)
	c.Assert(sg.exposePending, Equals, false)
	c.Assert(sg.State, Equals, types.InstanceState(types.InstanceStateRunning))
	restore()

	// A local engine takes the head lvol before Sync runs: nothing is owed.
	sg.exposePending = true
	_, started, restore = mockShardGroupExposeBdev(nil, nil)
	defer restore()
	_, notAttachable, err := sg.StopExposeForLocalAttach(nil, "10.0.0.1:20002")
	exposed = false
	c.Assert(err, IsNil)
	c.Assert(notAttachable, Equals, "")
	c.Assert(sg.exposePending, Equals, false)
	c.Assert(sg.Sync(nil), IsNil)
	c.Assert(sg.IsExposed, Equals, false)
	c.Assert(*started, HasLen, 0)
}

// fakeRevertSPDK stands in for SPDK in SnapshotRevert and Sync tests. The
// lvstore holds one snapshot, snap-1, and the head lvol while headUUID is set.
type fakeRevertSPDK struct {
	headUUID    string
	exposedUUID string // head lvol behind the export, "" while not exposed
	expose      int    // number of expose calls

	deleteErr, cloneErr, exposeErr error
}

// install replaces the SPDK calls SnapshotRevert and Sync make with f. Call
// the returned restore function at the end of the test to put the real
// functions back.
func (f *fakeRevertSPDK) install(sg *ShardGroup) (restore func()) {
	exposed := false
	restoreSync := mockShardGroupSyncSPDK(sg, &exposed)
	_, _, restoreExpose := mockShardGroupExposeBdev(nil, nil)
	origDelete, origClone := shardGroupLvolDelete, shardGroupLvolClone

	shardGroupGetNvmfSubsystemMap = func(_ *spdkclient.Client) (map[string]*spdktypes.NvmfSubsystem, error) {
		if f.exposedUUID == "" {
			return map[string]*spdktypes.NvmfSubsystem{}, nil
		}
		return map[string]*spdktypes.NvmfSubsystem{sg.Nqn: {ListenAddresses: []spdktypes.NvmfSubsystemListenAddress{
			{Trtype: spdktypes.NvmeTransportTypeTCP, Trsvcid: fmt.Sprintf("%d", sg.Port)},
		}}}, nil
	}
	shardGroupGetBdevLvolMapWithFilter = func(_ *spdkclient.Client, _ func(*spdktypes.BdevInfo) bool) (map[string]*spdktypes.BdevInfo, error) {
		lvols := map[string]*spdktypes.BdevInfo{
			"snap-1": {DriverSpecific: &spdktypes.BdevDriverSpecific{Lvol: &spdktypes.BdevDriverSpecificLvol{Snapshot: true}}},
		}
		if f.headUUID != "" {
			lvols[sg.HeadLvolName] = &spdktypes.BdevInfo{DriverSpecific: &spdktypes.BdevDriverSpecific{Lvol: &spdktypes.BdevDriverSpecificLvol{}}}
		}
		return lvols, nil
	}
	shardGroupStopExposeBdev = func(_ *spdkclient.Client, _ string) error {
		f.exposedUUID = ""
		return nil
	}
	shardGroupStartExposeBdev = func(_ *spdkclient.Client, _, bdevUUID, _, _, _ string) error {
		f.expose++
		if f.exposeErr != nil {
			return f.exposeErr
		}
		f.exposedUUID = bdevUUID
		return nil
	}
	shardGroupLvolDelete = func(_ *spdkclient.Client, _ string) error {
		if f.deleteErr != nil {
			return f.deleteErr
		}
		f.headUUID = ""
		return nil
	}
	shardGroupLvolClone = func(_ *spdkclient.Client, _, _ string) (string, error) {
		if f.cloneErr != nil {
			return "", f.cloneErr
		}
		f.headUUID = "head-uuid-b"
		return f.headUUID, nil
	}
	return func() {
		shardGroupLvolDelete, shardGroupLvolClone = origDelete, origClone
		restoreExpose()
		restoreSync()
	}
}

// newRevertShardGroup returns a Running ShardGroup for SnapshotRevert tests.
func newRevertShardGroup() *ShardGroup {
	sg := newExposedLocalShardGroup()
	sg.ClusterSize = 4 << 20
	sg.UpdateCh = make(chan interface{}, 10)
	return sg
}

// SnapshotRevert exposes the new head lvol only if the old one was exposed.
func (s *TestSuite) TestSnapshotRevertKeepsExposure(c *C) {
	fmt.Println("Testing ShardGroup.SnapshotRevert exposes the new head lvol only if the old one was exposed")

	for _, exposed := range []bool{true, false} {
		comment := Commentf("exposed %v", exposed)
		sg := newRevertShardGroup()
		sg.IsExposed = exposed
		f := &fakeRevertSPDK{headUUID: sg.HeadLvolUUID}
		if exposed {
			f.exposedUUID = sg.HeadLvolUUID
		}
		restore := f.install(sg)
		err := sg.SnapshotRevert(nil, "snap-1")
		restore()

		c.Assert(err, IsNil, comment)
		c.Assert(sg.HeadLvolUUID, Equals, "head-uuid-b", comment)
		c.Assert(sg.IsExposed, Equals, exposed, comment)
		c.Assert(sg.exposePending, Equals, false, comment)
		if exposed {
			c.Assert(f.exposedUUID, Equals, "head-uuid-b", comment)
		} else {
			c.Assert(f.expose, Equals, 0, comment)
		}
	}
}

// When the new head lvol cannot be exposed after a revert, the ShardGroup
// stays Running and Sync exposes the new head lvol.
func (s *TestSuite) TestSyncExposesHeadAfterRevertFailedToExpose(c *C) {
	fmt.Println("Testing Sync exposes the new head lvol after a revert failed to expose it")

	sg := newRevertShardGroup()
	f := &fakeRevertSPDK{headUUID: sg.HeadLvolUUID, exposedUUID: sg.HeadLvolUUID, exposeErr: fmt.Errorf("expose failed")}
	defer f.install(sg)()

	c.Assert(sg.SnapshotRevert(nil, "snap-1"), ErrorMatches, ".*expose failed.*")
	c.Assert(sg.Sync(nil), IsNil)
	c.Assert(sg.State, Equals, types.InstanceState(types.InstanceStateRunning))

	f.exposeErr = nil
	c.Assert(sg.Sync(nil), IsNil)
	c.Assert(sg.State, Equals, types.InstanceState(types.InstanceStateRunning))
	c.Assert(sg.IsExposed, Equals, true)
	c.Assert(f.exposedUUID, Equals, "head-uuid-b")
}

// When the old head lvol cannot be deleted, the revert can be called again,
// and the second call exposes the new head lvol.
func (s *TestSuite) TestSnapshotRevertCanBeRetried(c *C) {
	fmt.Println("Testing ShardGroup.SnapshotRevert can be retried after it failed to delete the head lvol")

	// syncBetween: Sync runs between the two calls and exposes the old head.
	for _, syncBetween := range []bool{true, false} {
		comment := Commentf("syncBetween %v", syncBetween)
		sg := newRevertShardGroup()
		f := &fakeRevertSPDK{headUUID: sg.HeadLvolUUID, exposedUUID: sg.HeadLvolUUID, deleteErr: fmt.Errorf("delete failed")}
		restore := f.install(sg)

		firstErr := sg.SnapshotRevert(nil, "snap-1")
		if syncBetween {
			c.Check(sg.Sync(nil), IsNil, comment)
			c.Check(f.exposedUUID, Equals, "head-uuid-a", comment)
		}
		f.deleteErr = nil
		secondErr := sg.SnapshotRevert(nil, "snap-1")
		restore()

		c.Assert(firstErr, ErrorMatches, ".*delete failed.*", comment)
		c.Assert(secondErr, IsNil, comment)
		c.Assert(sg.State, Equals, types.InstanceState(types.InstanceStateRunning), comment)
		c.Assert(sg.IsExposed, Equals, true, comment)
		c.Assert(f.exposedUUID, Equals, "head-uuid-b", comment)
	}
}

// After a failed clone there is no head lvol. Sync does not try to expose
// one, and the ShardGroup stays Running.
func (s *TestSuite) TestSyncSkipsExposeWithoutHeadLvol(c *C) {
	fmt.Println("Testing Sync does not expose a head lvol that a failed revert left missing")

	sg := newRevertShardGroup()
	f := &fakeRevertSPDK{headUUID: sg.HeadLvolUUID, exposedUUID: sg.HeadLvolUUID, cloneErr: fmt.Errorf("clone failed")}
	defer f.install(sg)()

	c.Assert(sg.SnapshotRevert(nil, "snap-1"), ErrorMatches, ".*clone failed.*")
	c.Assert(sg.Sync(nil), ErrorMatches, ".*failed to find head lvol.*")
	c.Assert(sg.State, Equals, types.InstanceState(types.InstanceStateRunning))
	c.Assert(f.expose, Equals, 0)
}

// Only a Running ShardGroup at the requested address can be attached
// locally. Anything else stays exposed and is reported as not attachable
// with the reason, so the engine connects over NVMe-oF instead. Only a
// Running ShardGroup gets its head lvol exposed again.
func (s *TestSuite) TestLocalHeadLvolAttachRequiresRunningAtAddress(c *C) {
	fmt.Println("Testing only a Running ShardGroup at the requested address can be attached directly and exposed again")

	stopped, started, restore := mockShardGroupExposeBdev(nil, nil)
	defer restore()

	// Same name, but the request points to a ShardGroup on another node.
	sg := newExposedLocalShardGroup()
	_, notAttachable, err := sg.StopExposeForLocalAttach(nil, "10.0.0.2:20002")
	c.Assert(err, IsNil)
	c.Assert(notAttachable, Matches, ".*10.0.0.2:20002.*10.0.0.1:20002.*")
	c.Assert(sg.IsExposed, Equals, true)

	for _, state := range []types.InstanceState{
		types.InstanceStatePending,
		types.InstanceStateStopped,
		types.InstanceStateError,
		types.InstanceStateTerminating,
	} {
		sg := newExposedLocalShardGroup()
		sg.State = state

		_, notAttachable, err := sg.StopExposeForLocalAttach(nil, "10.0.0.1:20002")
		c.Assert(err, IsNil, Commentf("state %v", state))
		c.Assert(notAttachable, Matches, ".*not running.*", Commentf("state %v", state))
		c.Assert(sg.IsExposed, Equals, true, Commentf("state %v", state))

		sg.IsExposed = false
		c.Assert(sg.StartExposeAfterLocalDetach(nil), IsNil)
		c.Assert(sg.IsExposed, Equals, false)
	}
	c.Assert(*stopped, HasLen, 0)
	c.Assert(*started, HasLen, 0)
}
