package spdk

import (
	"context"
	"errors"
	"fmt"
	"runtime"
	"strings"
	"sync/atomic"
	"time"

	"go.uber.org/multierr"

	cockroacherrors "github.com/cockroachdb/errors"
	grpccodes "google.golang.org/grpc/codes"
	grpcstatus "google.golang.org/grpc/status"

	"github.com/longhorn/types/pkg/generated/spdkrpc"

	spdkjsonrpc "github.com/longhorn/go-spdk-helper/pkg/jsonrpc"
	spdktypes "github.com/longhorn/go-spdk-helper/pkg/spdk/types"

	lhtypes "github.com/longhorn/longhorn-spdk-engine/pkg/types"

	. "gopkg.in/check.v1"
)

func (s *TestSuite) TestNewReplicaExistingReplicaUpdatesMetadataIdempotently(c *C) {
	server := &Server{
		replicaMap: map[string]*Replica{
			"r1": NewReplica(context.Background(), "r1", "disk-a", "uuid-a", 1024, true, make(chan interface{}, 1), nil),
		},
	}

	replica, err := server.newReplica(&spdkrpc.ReplicaCreateRequest{
		Name:     "r1",
		LvsName:  "disk-b",
		LvsUuid:  "uuid-b",
		SpecSize: 2 << 20,
	})

	c.Assert(err, IsNil)
	c.Assert(replica, Equals, server.replicaMap["r1"])
	c.Assert(replica.SpecSize, Equals, uint64(2<<20))
	c.Assert(replica.LvsName, Equals, "disk-b")
	c.Assert(replica.LvsUUID, Equals, "uuid-b")
}

func (s *TestSuite) TestNewReplicaExistingReplicaAllowsMatchingMetadata(c *C) {
	server := &Server{
		replicaMap: map[string]*Replica{
			"r1": NewReplica(context.Background(), "r1", "disk-a", "uuid-a", 1024, true, make(chan interface{}, 1), nil),
		},
	}

	replica, err := server.newReplica(&spdkrpc.ReplicaCreateRequest{
		Name:     "r1",
		LvsName:  "disk-a",
		LvsUuid:  "uuid-a",
		SpecSize: 1 << 20,
	})

	c.Assert(err, IsNil)
	c.Assert(replica, Equals, server.replicaMap["r1"])
}

func (s *TestSuite) TestBuildBdevLvolMap(c *C) {
	fmt.Println("Testing buildBdevLvolMap with valid lvol, invalid lvol with extra alias, and non-lvol bdev")

	lvolValid := spdktypes.BdevInfo{
		BdevInfoBasic: spdktypes.BdevInfoBasic{
			Name:        "lvol-valid",
			Aliases:     []string{"lvs-a/replica-a"},
			ProductName: spdktypes.BdevProductNameLvol,
		},
		DriverSpecific: &spdktypes.BdevDriverSpecific{
			Lvol: &spdktypes.BdevDriverSpecificLvol{},
		},
	}
	lvolInvalidAlias := spdktypes.BdevInfo{
		BdevInfoBasic: spdktypes.BdevInfoBasic{
			Name:        "lvol-invalid-alias",
			Aliases:     []string{"lvs-a/replica-b", "extra"},
			ProductName: spdktypes.BdevProductNameLvol,
		},
		DriverSpecific: &spdktypes.BdevDriverSpecific{
			Lvol: &spdktypes.BdevDriverSpecificLvol{},
		},
	}
	raid := spdktypes.BdevInfo{
		BdevInfoBasic: spdktypes.BdevInfoBasic{
			Name:        "raid-a",
			ProductName: spdktypes.BdevProductNameRaid,
		},
		DriverSpecific: &spdktypes.BdevDriverSpecific{
			Raid: &spdktypes.BdevRaidInfo{},
		},
	}

	m := buildBdevLvolMap([]spdktypes.BdevInfo{lvolValid, lvolInvalidAlias, raid})
	c.Assert(len(m), Equals, 1)
	c.Assert(m["replica-a"], NotNil)
	c.Assert(m["replica-a"].Name, Equals, "lvol-valid")
}

func (s *TestSuite) TestBuildBdevLvolMapIgnoresInvalidDriverSpecific(c *C) {
	fmt.Println("Testing buildBdevLvolMap ignores invalid driver specific")

	lvolMissingDriverSpecific := spdktypes.BdevInfo{
		BdevInfoBasic: spdktypes.BdevInfoBasic{
			Name:        "lvol-invalid",
			Aliases:     []string{"lvs-a/replica-a"},
			ProductName: spdktypes.BdevProductNameLvol,
		},
		DriverSpecific: nil,
	}

	m := buildBdevLvolMap([]spdktypes.BdevInfo{lvolMissingDriverSpecific})
	c.Assert(len(m), Equals, 0)
}

func (s *TestSuite) TestBuildLvsUUIDNameMap(c *C) {
	fmt.Println("Testing buildLvsUUIDNameMap with valid lvs list")

	lvsList := []spdktypes.LvstoreInfo{
		{UUID: "uuid-a", Name: "disk-a"},
		{UUID: "uuid-b", Name: "disk-b"},
	}

	m := buildLvsUUIDNameMap(lvsList)
	c.Assert(len(m), Equals, 2)
	c.Assert(m["uuid-a"], Equals, "disk-a")
	c.Assert(m["uuid-b"], Equals, "disk-b")
}

func (s *TestSuite) TestIsOrphanRebuildingLvol(c *C) {
	replicaMap := map[string]*Replica{
		"vol-r-11111111": {},
	}
	bdevLvolMap := map[string]*spdktypes.BdevInfo{
		"vol-r-22222222": {},
	}

	testCases := []struct {
		lvolName string
		expected bool
	}{
		// Left by an interrupted rebuilding
		{"vol-r-aaaaaaaa-rebuilding", true},
		// The volume name contains "-snap-"
		{"data-snap-vol-r-aaaaaaaa-rebuilding", true},
		// The replica record exists
		{"vol-r-11111111-rebuilding", false},
		// The replica head bdev exists
		{"vol-r-22222222-rebuilding", false},
		// Not a rebuilding lvol
		{"vol-r-aaaaaaaa", false},
		{"vol-r-aaaaaaaa-snap-snap1", false},
		// Not a rebuilding lvol of a replica
		{"vol-rebuilding", false},
		// A snapshot lvol whose snapshot name ends with the rebuilding suffix, or the rebuilding lvol of a volume
		// whose name contains the snapshot infix. They cannot be told apart, so the lvol is kept.
		{"vol-r-aaaaaaaa-snap-x-r-bbbbbbbb-rebuilding", false},
		{"vol-r-11111111-snap-x-r-bbbbbbbb-rebuilding", false},
	}
	for _, tc := range testCases {
		c.Assert(isOrphanRebuildingLvol(tc.lvolName, replicaMap, bdevLvolMap), Equals, tc.expected, Commentf("lvol %v", tc.lvolName))
	}
}

func (s *TestSuite) TestIsDegradedReplicaHead(c *C) {
	lvolList := []spdktypes.LvolInfo{
		{Name: "vol-r-aaaaaaaa", IsDegraded: true},
		{Name: "vol-r-aaaaaaaa-snap-snap1", IsDegraded: true, IsSnapshot: true},
		{Name: "vol-r-aaaaaaaa-rebuilding", IsDegraded: true},
		// A degraded snapshot lvol whose snapshot name looks like a replica name
		{Name: "vol-r-aaaaaaaa-snap-x-r-bbbbbbbb", IsDegraded: true, IsSnapshot: true},
		// The same without clones after the lvstore is reloaded
		{Name: "vol-r-aaaaaaaa-snap-y-r-cccccccc", IsDegraded: true},
		// The replica of a volume whose name contains the snapshot infix
		{Name: "vol-r-dddddddd-snap-z-r-eeeeeeee", IsDegraded: true},
		// Not degraded
		{Name: "vol-r-ffffffff"},
		// The replica of a volume whose name contains the snapshot infix, and an unrelated lvol in another lvstore
		{Name: "vol-r-gggggggg-snap-z-r-hhhhhhhh", IsDegraded: true},
		{Name: "vol-r-gggggggg"},
	}
	lvolList[len(lvolList)-1].Lvs.UUID = "another-lvstore"
	expected := map[string]bool{
		"vol-r-aaaaaaaa":                   true,
		"vol-r-dddddddd-snap-z-r-eeeeeeee": true,
		"vol-r-gggggggg-snap-z-r-hhhhhhhh": true,
	}
	for idx := range lvolList {
		c.Assert(isDegradedReplicaHead(&lvolList[idx], lvolList), Equals, expected[lvolList[idx].Name], Commentf("lvol %+v", lvolList[idx]))
	}
}

func (s *TestSuite) TestHasDegradedReplicaLvol(c *C) {
	lvolList := []spdktypes.LvolInfo{
		{Name: "vol-r-11111111", IsDegraded: true},
		{Name: "vol-r-22222222-snap-snap1", IsDegraded: true, IsSnapshot: true},
		{Name: "vol-r-33333333"},
		{Name: "vol-r-33333333-snap-snap1", IsSnapshot: true},
		{Name: "vol-r-44444444-copy-r-55555555", IsDegraded: true},
	}

	// The head is degraded
	c.Assert(hasDegradedReplicaLvol("vol-r-11111111", lvolList), Equals, true)
	// Only a degraded snapshot lvol
	c.Assert(hasDegradedReplicaLvol("vol-r-22222222", lvolList), Equals, true)
	// The head and the snapshot lvol are not degraded
	c.Assert(hasDegradedReplicaLvol("vol-r-33333333", lvolList), Equals, false)
	// The degraded head of another replica has the replica name as the prefix
	c.Assert(hasDegradedReplicaLvol("vol-r-44444444", lvolList), Equals, false)
}

func (s *TestSuite) TestGetReplicaNameFromHeadlessSnapshotLvol(c *C) {
	lvolList := []spdktypes.LvolInfo{
		{Name: "vol-r-22222222"},
		{Name: "vol-r-33333333", IsDegraded: true},
		{Name: "vol-r-44444444"},
	}
	lvolList[len(lvolList)-1].Lvs.UUID = "another-lvstore"

	testCases := map[string]string{
		// A snapshot lvol without the head
		"vol-r-11111111-snap-snap1": "vol-r-11111111",
		// The head lvol exists, with or without a bdev
		"vol-r-22222222-snap-snap1": "",
		"vol-r-33333333-snap-snap1": "",
		// The lvol with the head name is in another lvstore
		"vol-r-44444444-snap-snap1": "vol-r-44444444",
		// Not a snapshot lvol
		"vol-r-11111111":            "",
		"vol-r-11111111-rebuilding": "",
		"vol-snap-snap1":            "",
		"-r-11111111-snap-snap1":    "",
		// The lvol may belong to the replica of the volume vol-r-11111111-snap-vol
		"vol-r-11111111-snap-vol-r-55555555":            "",
		"vol-r-11111111-snap-vol-r-55555555-snap-snap1": "",
		"vol-r-11111111-snap-vol-r-55555555-rebuilding": "",
		// The lvol is a backing image or a shard
		"bi-img-r-11111111-snap-img-disk-lvstore": "",
		"shard-vol-r-11111111-snap-vol-0":         "",
	}
	for lvolName, expected := range testCases {
		c.Assert(getReplicaNameFromHeadlessSnapshotLvol(lvolName, "", lvolList), Equals, expected, Commentf("lvol %s", lvolName))
	}
}

func (s *TestSuite) TestDetectReplicasWithoutHeadBdev(c *C) {
	lvolList := []spdktypes.LvolInfo{
		{Name: "vol-r-11111111", IsDegraded: true},
		{Name: "vol-r-22222222-snap-snap1", IsSnapshot: true},
		{Name: "vol-r-33333333"},
		{Name: "vol-r-33333333-snap-snap1", IsSnapshot: true},
	}
	server := &Server{ctx: context.Background()}

	// The lvols of a disk being created may not be all listed
	state := &verifyState{replicaMap: map[string]*Replica{}, replicaMapForSync: map[string]*Replica{}, isDiskCreating: true}
	server.detectReplicasWithoutHeadBdev(state, lvolList)
	c.Assert(len(state.replicaMap), Equals, 0)
	c.Assert(len(state.replicaMapForSync), Equals, 0)

	state.isDiskCreating = false
	server.detectReplicasWithoutHeadBdev(state, lvolList)
	c.Assert(len(state.replicaMap), Equals, 2)
	c.Assert(len(state.replicaMapForSync), Equals, 2)
	c.Assert(state.replicaMap["vol-r-11111111"], NotNil)
	c.Assert(state.replicaMap["vol-r-22222222"], NotNil)
}

func (s *TestSuite) TestHandleVerifyErrorBrokenPipe(c *C) {
	fmt.Println("Testing handleVerifyError with broken pipe error")

	replica := NewReplica(context.Background(), "r1", "disk-a", "uuid-a", 1024, true, make(chan interface{}, 1), nil)
	engine := NewEngine("e1", "vol-a", lhtypes.FrontendSPDKTCPBlockdev, 1024, make(chan interface{}, 1), defaultTestSnapshotMaxCount, nil)
	engineFrontend := NewEngineFrontend("ef1", "e1", "vol-a", lhtypes.FrontendSPDKTCPBlockdev, 1024, 0, 0, make(chan interface{}, 1), nil)

	replica.State = lhtypes.InstanceStateRunning
	engine.State = lhtypes.InstanceStateRunning
	engineFrontend.State = lhtypes.InstanceStateRunning

	state := &verifyState{
		replicaMapForSync: map[string]*Replica{
			"r1": replica,
		},
		engineMapForSync: map[string]*Engine{
			"e1": engine,
		},
		engineFrontendForSync: map[string]*EngineFrontend{
			"ef1": engineFrontend,
		},
	}

	brokenPipeErr := spdkjsonrpc.JSONClientError{
		ID:          1,
		Method:      "mock",
		ErrorDetail: errors.New("write: broken pipe"),
	}
	server := &Server{}
	server.handleVerifyError(brokenPipeErr, state)

	c.Assert(replica.State, Equals, lhtypes.InstanceState(lhtypes.InstanceStateError))
	c.Assert(engine.State, Equals, lhtypes.InstanceState(lhtypes.InstanceStateError))
	c.Assert(engineFrontend.State, Equals, lhtypes.InstanceState(lhtypes.InstanceStateError))
}

func (s *TestSuite) TestHandleVerifyErrorNonBrokenPipeNoStateChange(c *C) {
	fmt.Println("Testing handleVerifyError with non-broken pipe error does not change state")

	replica := NewReplica(context.Background(), "r1", "disk-a", "uuid-a", 1024, true, make(chan interface{}, 1), nil)
	replica.State = lhtypes.InstanceStateRunning

	state := &verifyState{
		replicaMapForSync: map[string]*Replica{
			"r1": replica,
		},
		engineMapForSync:      map[string]*Engine{},
		engineFrontendForSync: map[string]*EngineFrontend{},
	}

	server := &Server{}
	server.handleVerifyError(errors.New("any other error"), state)

	c.Assert(replica.State, Equals, lhtypes.InstanceState(lhtypes.InstanceStateRunning))
}

func (s *TestSuite) TestHandleVerifyErrorNoopForNilError(c *C) {
	fmt.Println("Testing handleVerifyError with nil error does not change state")

	replica := NewReplica(context.Background(), "r1", "disk-a", "uuid-a", 1024, true, make(chan interface{}, 1), nil)
	replica.State = lhtypes.InstanceStateRunning

	state := &verifyState{
		replicaMapForSync: map[string]*Replica{
			"r1": replica,
		},
		engineMapForSync:      map[string]*Engine{},
		engineFrontendForSync: map[string]*EngineFrontend{},
	}

	server := &Server{}
	server.handleVerifyError(nil, state)

	c.Assert(replica.State, Equals, lhtypes.InstanceState(lhtypes.InstanceStateRunning))
}

func (s *TestSuite) TestHandleVerifyErrorBrokenPipeKeepsStoppedAndError(c *C) {
	fmt.Println("Testing handleVerifyError with broken pipe error keeps stopped and error states")

	replicaStopped := NewReplica(context.Background(), "r-stopped", "disk-a", "uuid-a", 1024, true, make(chan interface{}, 1), nil)
	replicaStopped.State = lhtypes.InstanceStateStopped

	engineErrored := NewEngine("e-err", "vol-a", lhtypes.FrontendSPDKTCPBlockdev, 1024, make(chan interface{}, 1), defaultTestSnapshotMaxCount, nil)
	engineErrored.State = lhtypes.InstanceStateError

	engineFrontendRunning := NewEngineFrontend("ef-run", "e-err", "vol-a", lhtypes.FrontendSPDKTCPBlockdev, 1024, 0, 0, make(chan interface{}, 1), nil)
	engineFrontendRunning.State = lhtypes.InstanceStateRunning

	state := &verifyState{
		replicaMapForSync: map[string]*Replica{
			"r-stopped": replicaStopped,
		},
		engineMapForSync: map[string]*Engine{
			"e-err": engineErrored,
		},
		engineFrontendForSync: map[string]*EngineFrontend{
			"ef-run": engineFrontendRunning,
		},
	}

	brokenPipeErr := spdkjsonrpc.JSONClientError{
		ID:          1,
		Method:      "mock",
		ErrorDetail: errors.New("write: broken pipe"),
	}
	server := &Server{}
	server.handleVerifyError(brokenPipeErr, state)

	c.Assert(replicaStopped.State, Equals, lhtypes.InstanceState(lhtypes.InstanceStateStopped))
	c.Assert(engineErrored.State, Equals, lhtypes.InstanceState(lhtypes.InstanceStateError))
	c.Assert(engineFrontendRunning.State, Equals, lhtypes.InstanceState(lhtypes.InstanceStateError))
}

func (s *TestSuite) TestShardSetErrorState(c *C) {
	fmt.Println("Testing Shard.SetErrorState transitions and update broadcast")

	sh := NewShard("vol-a", 0, "disk-a", "uuid-a", 1<<20, make(chan interface{}, 1))
	sh.State = lhtypes.InstanceStateRunning
	sh.SetErrorState()
	c.Assert(sh.State, Equals, lhtypes.InstanceState(lhtypes.InstanceStateError))
	c.Assert(len(sh.UpdateCh), Equals, 1)

	// Stopped and Error states are left untouched, with no broadcast.
	for _, state := range []lhtypes.InstanceState{lhtypes.InstanceStateStopped, lhtypes.InstanceStateError} {
		sh := NewShard("vol-a", 0, "disk-a", "uuid-a", 1<<20, make(chan interface{}, 1))
		sh.State = state
		sh.SetErrorState()
		c.Assert(sh.State, Equals, state)
		c.Assert(len(sh.UpdateCh), Equals, 0)
	}
}

func (s *TestSuite) TestShardGroupSetErrorState(c *C) {
	fmt.Println("Testing ShardGroup.SetErrorState transitions and update broadcast")

	sg := NewShardGroup(context.Background(), "sg-1", "vol-1", 4<<20, 2, 1, 64,
		map[string]*ShardEndpoint{}, false, make(chan interface{}, 1))
	sg.State = lhtypes.InstanceStateRunning
	sg.SetErrorState()
	c.Assert(sg.State, Equals, lhtypes.InstanceState(lhtypes.InstanceStateError))
	c.Assert(len(sg.UpdateCh), Equals, 1)

	// Stopped and Error states are left untouched, with no broadcast.
	for _, state := range []lhtypes.InstanceState{lhtypes.InstanceStateStopped, lhtypes.InstanceStateError} {
		sg := NewShardGroup(context.Background(), "sg-1", "vol-1", 4<<20, 2, 1, 64,
			map[string]*ShardEndpoint{}, false, make(chan interface{}, 1))
		sg.State = state
		sg.SetErrorState()
		c.Assert(sg.State, Equals, state)
		c.Assert(len(sg.UpdateCh), Equals, 0)
	}
}

func (s *TestSuite) TestHandleVerifyErrorBrokenPipeMarksShardsAndShardGroups(c *C) {
	fmt.Println("Testing handleVerifyError with broken pipe error marks shards and shardgroups as error")

	shardRunning := NewShard("vol-1", 0, "disk-a", "uuid-a", 1<<20, make(chan interface{}, 1))
	shardRunning.State = lhtypes.InstanceStateRunning
	shardStopped := NewShard("vol-1", 1, "disk-a", "uuid-a", 1<<20, make(chan interface{}, 1))
	shardStopped.State = lhtypes.InstanceStateStopped

	sgRunning := NewShardGroup(context.Background(), "sg-run", "vol-1", 4<<20, 2, 1, 64,
		map[string]*ShardEndpoint{}, false, make(chan interface{}, 1))
	sgRunning.State = lhtypes.InstanceStateRunning
	sgErrored := NewShardGroup(context.Background(), "sg-err", "vol-1", 4<<20, 2, 1, 64,
		map[string]*ShardEndpoint{}, false, make(chan interface{}, 1))
	sgErrored.State = lhtypes.InstanceStateError

	state := &verifyState{
		replicaMapForSync:     map[string]*Replica{},
		engineMapForSync:      map[string]*Engine{},
		engineFrontendForSync: map[string]*EngineFrontend{},
		shardMapForSync: map[string]*Shard{
			shardRunning.Name: shardRunning,
			shardStopped.Name: shardStopped,
		},
		shardGroupMapForSync: map[string]*ShardGroup{
			sgRunning.Name: sgRunning,
			sgErrored.Name: sgErrored,
		},
	}

	brokenPipeErr := spdkjsonrpc.JSONClientError{
		ID:          1,
		Method:      "mock",
		ErrorDetail: errors.New("write: broken pipe"),
	}
	server := &Server{}
	server.handleVerifyError(brokenPipeErr, state)

	c.Assert(shardRunning.State, Equals, lhtypes.InstanceState(lhtypes.InstanceStateError))
	c.Assert(shardStopped.State, Equals, lhtypes.InstanceState(lhtypes.InstanceStateStopped))
	c.Assert(sgRunning.State, Equals, lhtypes.InstanceState(lhtypes.InstanceStateError))
	c.Assert(sgErrored.State, Equals, lhtypes.InstanceState(lhtypes.InstanceStateError))
}

func (s *TestSuite) TestNewVerifyStateLockedCopiesMaps(c *C) {
	fmt.Println("Testing newVerifyState creates copies of maps while locked")

	server := &Server{
		replicaMap: map[string]*Replica{
			"r1": NewReplica(context.Background(), "r1", "disk-a", "uuid-a", 1024, true, make(chan interface{}, 1), nil),
		},
		engineMap: map[string]*Engine{
			"e1": NewEngine("e1", "vol-a", lhtypes.FrontendSPDKTCPBlockdev, 1024, make(chan interface{}, 1), defaultTestSnapshotMaxCount, nil),
		},
		engineFrontendMap: map[string]*EngineFrontend{
			"ef1": NewEngineFrontend("ef1", "e1", "vol-a", lhtypes.FrontendSPDKTCPBlockdev, 1024, 0, 0, make(chan interface{}, 1), nil),
		},
		backingImageMap: map[string]*BackingImage{
			"bi1": NewBackingImage(context.Background(), "bi1", "uuid-bi1", "disk-uuid", 1024, "checksum", make(chan interface{}, 1), nil),
		},
		spdkClient: nil,
	}

	server.Lock()
	state := server.newVerifyState()
	server.Unlock()

	c.Assert(len(state.replicaMap), Equals, 1)
	c.Assert(len(state.replicaMapForSync), Equals, 1)
	c.Assert(len(state.engineMapForSync), Equals, 1)
	c.Assert(len(state.engineFrontendForSync), Equals, 1)
	c.Assert(len(state.backingImageMap), Equals, 1)
	c.Assert(len(state.backingImageForSync), Equals, 1)
	c.Assert(state.spdkClient, IsNil)

	_, ok := state.replicaMap["r1"]
	c.Assert(ok, Equals, true)
	_, ok = state.engineMapForSync["e1"]
	c.Assert(ok, Equals, true)
	_, ok = state.engineFrontendForSync["ef1"]
	c.Assert(ok, Equals, true)
	_, ok = state.backingImageMap["bi1"]
	c.Assert(ok, Equals, true)
}

func (s *TestSuite) TestNewVerifyStateDetectsDiskCreating(c *C) {
	ready := NewDisk("disk-a", "uuid-a", "/dev/a", "", 4096)
	ready.State = DiskStateReady
	server := &Server{diskMap: map[string]*Disk{"disk-a": ready}}

	server.Lock()
	state := server.newVerifyState()
	server.Unlock()
	c.Assert(state.isDiskCreating, Equals, false)

	server.diskMap["disk-b"] = NewDisk("disk-b", "uuid-b", "/dev/b", "", 4096)

	server.Lock()
	state = server.newVerifyState()
	server.Unlock()
	c.Assert(state.isDiskCreating, Equals, true)
}

func (s *TestSuite) TestApplyVerifiedStateSkipsConcurrentReplicaMutation(c *C) {
	fmt.Println("Testing applyVerifiedState skips stale replica map overwrite after concurrent mutation")

	r1 := NewReplica(context.Background(), "r1", "disk-a", "uuid-a", 1024, true, make(chan interface{}, 1), nil)
	r2 := NewReplica(context.Background(), "r2", "disk-a", "uuid-a", 1024, true, make(chan interface{}, 1), nil)
	replacement := NewReplica(context.Background(), "r2", "disk-a", "uuid-a", 1024, true, make(chan interface{}, 1), nil)

	server := &Server{
		replicaMap: map[string]*Replica{
			"r1": r1,
			"r2": replacement,
		},
		replicaMapGen:   2, // bumped by delete + create
		backingImageMap: map[string]*BackingImage{},
	}

	state := &verifyState{
		replicaMap: map[string]*Replica{
			"r1": r1,
			"r2": r2,
		},
		replicaMapGen:         0, // captured before the mutations
		replicaMapForSync:     map[string]*Replica{},
		engineMapForSync:      map[string]*Engine{},
		engineFrontendForSync: map[string]*EngineFrontend{},
		backingImageMap:       map[string]*BackingImage{},
		backingImageForSync:   map[string]*BackingImage{},
	}

	applied := server.applyVerifiedState(state)
	c.Assert(applied, Equals, false)

	server.RLock()
	defer server.RUnlock()
	c.Assert(server.replicaMap["r1"], Equals, r1)
	c.Assert(server.replicaMap["r2"], Equals, replacement)
}

func (s *TestSuite) TestApplyVerifiedStateSkipsConcurrentShardMutation(c *C) {
	fmt.Println("Testing applyVerifiedState skips stale shard map overwrite after concurrent mutation")

	sh1 := NewShard("vol-1", 0, "disk-a", "uuid-a", 1<<20, make(chan interface{}, 1))
	sh2 := NewShard("vol-1", 1, "disk-a", "uuid-a", 1<<20, make(chan interface{}, 1))
	replacement := NewShard("vol-1", 1, "disk-a", "uuid-a", 1<<20, make(chan interface{}, 1))

	server := &Server{
		replicaMap: map[string]*Replica{},
		shardMap: map[string]*Shard{
			sh1.Name: sh1,
			sh2.Name: replacement,
		},
		shardMapGen:     2, // bumped by delete + create
		backingImageMap: map[string]*BackingImage{},
	}

	state := &verifyState{
		replicaMap: map[string]*Replica{},
		shardMap: map[string]*Shard{
			sh1.Name: sh1,
			sh2.Name: sh2,
		},
		shardMapGen:           0, // captured before the mutations
		replicaMapForSync:     map[string]*Replica{},
		engineMapForSync:      map[string]*Engine{},
		engineFrontendForSync: map[string]*EngineFrontend{},
		backingImageMap:       map[string]*BackingImage{},
		backingImageForSync:   map[string]*BackingImage{},
	}

	applied := server.applyVerifiedState(state)
	c.Assert(applied, Equals, false)

	server.RLock()
	defer server.RUnlock()
	c.Assert(server.shardMap[sh1.Name], Equals, sh1)
	c.Assert(server.shardMap[sh2.Name], Equals, replacement)
}

func (s *TestSuite) TestApplyVerifiedStateSkipsConcurrentShardGroupMutation(c *C) {
	fmt.Println("Testing applyVerifiedState skips stale shardgroup map overwrite after concurrent mutation")

	sg1 := NewShardGroup(context.Background(), "sg-1", "vol-1", 4<<20, 2, 1, 64,
		map[string]*ShardEndpoint{}, false, make(chan interface{}, 1))
	replacement := NewShardGroup(context.Background(), "sg-1", "vol-1", 4<<20, 2, 1, 64,
		map[string]*ShardEndpoint{}, false, make(chan interface{}, 1))

	server := &Server{
		replicaMap: map[string]*Replica{},
		shardGroupMap: map[string]*ShardGroup{
			sg1.Name: replacement,
		},
		shardGroupMapGen: 2, // bumped by delete + create
		backingImageMap:  map[string]*BackingImage{},
	}

	state := &verifyState{
		replicaMap: map[string]*Replica{},
		shardGroupMap: map[string]*ShardGroup{
			sg1.Name: sg1,
		},
		shardGroupMapGen:      0, // captured before the mutations
		replicaMapForSync:     map[string]*Replica{},
		engineMapForSync:      map[string]*Engine{},
		engineFrontendForSync: map[string]*EngineFrontend{},
		backingImageMap:       map[string]*BackingImage{},
		backingImageForSync:   map[string]*BackingImage{},
	}

	applied := server.applyVerifiedState(state)
	c.Assert(applied, Equals, false)

	server.RLock()
	defer server.RUnlock()
	c.Assert(server.shardGroupMap[sg1.Name], Equals, replacement)
}

func (s *TestSuite) TestSyncVerifiedObjectsWithEmptyState(c *C) {
	fmt.Println("Testing syncVerifiedObjects with empty state")

	server := &Server{}
	state := &verifyState{
		replicaMapForSync:     map[string]*Replica{},
		engineMapForSync:      map[string]*Engine{},
		engineFrontendForSync: map[string]*EngineFrontend{},
		backingImageForSync:   map[string]*BackingImage{},
		spdkClient:            nil,
	}

	err := server.syncVerifiedObjects(state)
	c.Assert(err, IsNil)
}

func (s *TestSuite) TestEngineFrontendCreateRegistersNewFrontend(c *C) {
	fmt.Println("Testing EngineFrontendCreate registers a new frontend in the map")

	srv := &Server{
		engineFrontendMap: map[string]*EngineFrontend{},
		volumeHostLocks:   map[string]*volumeHostLockEntry{},
		updateChs: map[lhtypes.InstanceType]chan interface{}{
			lhtypes.InstanceTypeEngineFrontend: make(chan interface{}, 1),
		},
	}

	_, err := srv.EngineFrontendCreate(context.Background(), &spdkrpc.EngineFrontendCreateRequest{
		Name:       "ef-test",
		EngineName: "engine-a",
		VolumeName: "vol-a",
		Frontend:   lhtypes.FrontendSPDKTCPNvmf,
		SpecSize:   1024,
	})
	c.Assert(err, IsNil)

	srv.RLock()
	ef, ok := srv.engineFrontendMap["ef-test"]
	srv.RUnlock()

	c.Assert(ok, Equals, true)
	c.Assert(ef, NotNil)
	c.Assert(ef.Name, Equals, "ef-test")
	c.Assert(ef.EngineName, Equals, "engine-a")
	c.Assert(ef.VolumeName, Equals, "vol-a")
}

func (s *TestSuite) TestEngineFrontendCreateReturnsAlreadyExistsForDuplicate(c *C) {
	fmt.Println("Testing EngineFrontendCreate returns AlreadyExists for duplicate name")

	updateCh := make(chan interface{}, 1)

	existing := NewEngineFrontend("ef-dup", "engine-a", "vol-a", lhtypes.FrontendSPDKTCPNvmf, 1024, 0, 0, updateCh, nil)
	existing.State = lhtypes.InstanceStateRunning

	srv := &Server{
		engineFrontendMap: map[string]*EngineFrontend{
			"ef-dup": existing,
		},
		volumeHostLocks: map[string]*volumeHostLockEntry{},
		updateChs: map[lhtypes.InstanceType]chan interface{}{
			lhtypes.InstanceTypeEngineFrontend: updateCh,
		},
	}

	_, err := srv.EngineFrontendCreate(context.Background(), &spdkrpc.EngineFrontendCreateRequest{
		Name:       "ef-dup",
		EngineName: "engine-b",
		VolumeName: "vol-b",
		Frontend:   lhtypes.FrontendSPDKTCPNvmf,
		SpecSize:   2048,
	})
	c.Assert(err, NotNil)

	st, ok := grpcstatus.FromError(err)
	c.Assert(ok, Equals, true)
	c.Assert(st.Code(), Equals, grpccodes.AlreadyExists)

	// Original frontend should be untouched
	srv.RLock()
	ef := srv.engineFrontendMap["ef-dup"]
	srv.RUnlock()
	c.Assert(ef.EngineName, Equals, "engine-a")
}

func (s *TestSuite) TestEngineFrontendCreateDoesNotRegisterFailedFrontend(c *C) {
	fmt.Println("Testing EngineFrontendCreate does not leave a stale frontend after target address validation fails")

	srv := &Server{
		engineFrontendMap: map[string]*EngineFrontend{},
		volumeHostLocks:   map[string]*volumeHostLockEntry{},
		updateChs: map[lhtypes.InstanceType]chan interface{}{
			lhtypes.InstanceTypeEngineFrontend: make(chan interface{}, 1),
		},
	}

	// "2001:db8::1:9502" is intentionally an un-bracketed IPv6 with
	// port, which net.SplitHostPort cannot parse. This triggers a hard
	// error from Create(), verifying that the failed frontend is NOT
	// registered in the map.
	_, err := srv.EngineFrontendCreate(context.Background(), &spdkrpc.EngineFrontendCreateRequest{
		Name:          "ef-test",
		EngineName:    "engine-a",
		VolumeName:    "vol-a",
		Frontend:      lhtypes.FrontendSPDKTCPNvmf,
		SpecSize:      1024,
		TargetAddress: "2001:db8::1:9502",
	})
	c.Assert(err, NotNil)
	st, ok := grpcstatus.FromError(err)
	c.Assert(ok, Equals, true)
	c.Assert(st.Code(), Equals, grpccodes.InvalidArgument)

	srv.RLock()
	_, exists := srv.engineFrontendMap["ef-test"]
	srv.RUnlock()
	c.Assert(exists, Equals, false)

	// Retry with empty TargetAddress. splitHostPort("") returns ("", 0, nil)
	// so Create() proceeds without initiator work and succeeds, proving
	// the name is no longer blocked by the earlier failure.
	_, err = srv.EngineFrontendCreate(context.Background(), &spdkrpc.EngineFrontendCreateRequest{
		Name:       "ef-test",
		EngineName: "engine-a",
		VolumeName: "vol-a",
		Frontend:   lhtypes.FrontendSPDKTCPNvmf,
		SpecSize:   1024,
	})
	c.Assert(err, IsNil)

	srv.RLock()
	ef, exists := srv.engineFrontendMap["ef-test"]
	srv.RUnlock()
	c.Assert(exists, Equals, true)
	c.Assert(ef, NotNil)
}

func (s *TestSuite) TestEngineFrontendCreateRejectedWhileRestoreFrontendRegistered(c *C) {
	fmt.Println("Testing EngineFrontendCreate is rejected while a restore frontend of the same volume is still tearing down")

	// Every successful Create sends one update on this channel and nothing
	// drains it here, so the buffer must hold both successful creates below.
	updateCh := make(chan interface{}, 2)

	restoreEF := NewEngineFrontend("engine-a-restore", "engine-a", "vol-a", lhtypes.FrontendSPDKTCPBlockdev, 1024, 0, 0, updateCh, nil)

	srv := &Server{
		engineFrontendMap:  map[string]*EngineFrontend{},
		restoreFrontendMap: map[string]*EngineFrontend{"engine-a": restoreEF},
		volumeHostLocks:    map[string]*volumeHostLockEntry{},
		updateChs: map[lhtypes.InstanceType]chan interface{}{
			lhtypes.InstanceTypeEngineFrontend: updateCh,
		},
	}

	sameVolumeReq := &spdkrpc.EngineFrontendCreateRequest{
		Name:       "ef-test",
		EngineName: "engine-a",
		VolumeName: "vol-a",
		Frontend:   lhtypes.FrontendSPDKTCPNvmf,
		SpecSize:   1024,
	}

	_, err := srv.EngineFrontendCreate(context.Background(), sameVolumeReq)
	c.Assert(err, NotNil)
	c.Assert(grpcstatus.Code(err), Equals, grpccodes.FailedPrecondition)
	c.Assert(strings.Contains(err.Error(), "has not finished tearing down"), Equals, true)

	srv.RLock()
	_, exists := srv.engineFrontendMap["ef-test"]
	srv.RUnlock()
	c.Assert(exists, Equals, false)

	// A different volume uses a different NQN, so it is not affected.
	_, err = srv.EngineFrontendCreate(context.Background(), &spdkrpc.EngineFrontendCreateRequest{
		Name:       "ef-other",
		EngineName: "engine-b",
		VolumeName: "vol-b",
		Frontend:   lhtypes.FrontendSPDKTCPNvmf,
		SpecSize:   1024,
	})
	c.Assert(err, IsNil)

	// Once the restore frontend is unregistered, the same request succeeds.
	srv.Lock()
	delete(srv.restoreFrontendMap, "engine-a")
	srv.Unlock()

	_, err = srv.EngineFrontendCreate(context.Background(), sameVolumeReq)
	c.Assert(err, IsNil)

	srv.RLock()
	_, exists = srv.engineFrontendMap["ef-test"]
	srv.RUnlock()
	c.Assert(exists, Equals, true)
}

func (s *TestSuite) TestEngineFrontendCreateRejectedWhenRestoreFrontendRegistersDuringCreate(c *C) {
	fmt.Println("Testing EngineFrontendCreate is rejected when a restore frontend registers after the create passed its first lock section")

	updateCh := make(chan interface{}, 1)
	srv := &Server{
		engineFrontendMap:  map[string]*EngineFrontend{},
		restoreFrontendMap: map[string]*EngineFrontend{},
		volumeHostLocks:    map[string]*volumeHostLockEntry{},
		updateChs: map[lhtypes.InstanceType]chan interface{}{
			lhtypes.InstanceTypeEngineFrontend: updateCh,
		},
	}

	// Hold the volume host lock so the create blocks after its first
	// write-lock section and before its restore frontend check.
	unlockVolumeHost := srv.acquireVolumeHostLock("vol-a")

	createErrCh := make(chan error, 1)
	go func() {
		_, err := srv.EngineFrontendCreate(context.Background(), &spdkrpc.EngineFrontendCreateRequest{
			Name:       "ef-test",
			EngineName: "engine-a",
			VolumeName: "vol-a",
			Frontend:   lhtypes.FrontendSPDKTCPNvmf,
			SpecSize:   1024,
		})
		createErrCh <- err
	}()

	// Wait until the create is queued on the host lock: the test holds one
	// reference and the waiting create holds the second.
	deadline := time.Now().Add(5 * time.Second)
	for {
		srv.volumeHostLocksMu.Lock()
		entry := srv.volumeHostLocks["vol-a"]
		srv.volumeHostLocksMu.Unlock()
		if entry != nil && atomic.LoadInt32(&entry.refCount) == 2 {
			break
		}
		if time.Now().After(deadline) {
			c.Fatal("EngineFrontendCreate did not reach the volume host lock in time")
		}
		time.Sleep(10 * time.Millisecond)
	}

	// Register a restore frontend for the same volume, as EngineBackupRestore
	// does while it holds the host lock.
	restoreEF := NewEngineFrontend("engine-a-restore", "engine-a", "vol-a", lhtypes.FrontendSPDKTCPBlockdev, 1024, 0, 0, make(chan interface{}, 2), nil)
	srv.Lock()
	srv.restoreFrontendMap["engine-a"] = restoreEF
	srv.Unlock()

	unlockVolumeHost()

	var err error
	select {
	case err = <-createErrCh:
	case <-time.After(5 * time.Second):
		c.Fatal("EngineFrontendCreate did not return after the volume host lock was released")
	}
	c.Assert(err, NotNil)
	c.Assert(grpcstatus.Code(err), Equals, grpccodes.FailedPrecondition)
	c.Assert(strings.Contains(err.Error(), "has not finished tearing down"), Equals, true)

	srv.RLock()
	_, exists := srv.engineFrontendMap["ef-test"]
	srv.RUnlock()
	c.Assert(exists, Equals, false)
}

func (s *TestSuite) TestToEngineFrontendCreateGRPCErrorMapsKnownErrors(c *C) {
	fmt.Println("Testing toEngineFrontendCreateGRPCError maps known create failures to stable gRPC codes")

	testCases := []struct {
		name         string
		err          error
		expectedCode grpccodes.Code
	}{
		{
			name:         "invalid argument",
			err:          cockroacherrors.Wrap(ErrEngineFrontendCreateInvalidArgument, "bad target"),
			expectedCode: grpccodes.InvalidArgument,
		},
		{
			name:         "failed precondition",
			err:          cockroacherrors.Wrap(ErrEngineFrontendCreatePrecondition, "invalid state"),
			expectedCode: grpccodes.FailedPrecondition,
		},
		{
			name:         "existing grpc status preserved",
			err:          grpcstatus.Error(grpccodes.Unavailable, "transient"),
			expectedCode: grpccodes.Unavailable,
		},
	}

	for _, tc := range testCases {
		grpcErr := toEngineFrontendCreateGRPCError(tc.err, "failed to create engine frontend %v", "ef-test")
		st, ok := grpcstatus.FromError(grpcErr)
		c.Assert(ok, Equals, true, Commentf("case=%s", tc.name))
		c.Assert(st.Code(), Equals, tc.expectedCode, Commentf("case=%s", tc.name))
	}
}

func (s *TestSuite) TestToSwitchOverGRPCErrorMapsRestartRequiredToAborted(c *C) {
	fmt.Println("Testing toSwitchOverGRPCError maps a restart-required error to Aborted")

	restartRequiredErr := cockroacherrors.Wrapf(ErrSwitchOverRestartRequired, "failed to reload NVMe device info during promoting phase for %s", "ef-test")

	testCases := []struct {
		name         string
		err          error
		expectedCode grpccodes.Code
	}{
		{
			name:         "restart required",
			err:          restartRequiredErr,
			expectedCode: grpccodes.Aborted,
		},
		{
			name:         "restart required with failed rollback carrying a grpc status",
			err:          multierr.Append(restartRequiredErr, grpcstatus.Error(grpccodes.Unavailable, "failed to restore old target")),
			expectedCode: grpccodes.Aborted,
		},
		{
			name:         "internal failure",
			err:          cockroacherrors.Wrap(ErrSwitchOverTargetInternal, "failed to set ANA state"),
			expectedCode: grpccodes.Internal,
		},
		{
			name:         "precondition failure",
			err:          cockroacherrors.Wrap(ErrSwitchOverTargetPrecondition, "switchover is already in progress"),
			expectedCode: grpccodes.FailedPrecondition,
		},
	}

	for _, tc := range testCases {
		grpcErr := toSwitchOverGRPCError(tc.err, "failed to switch over target for %s", "ef-test")
		st, ok := grpcstatus.FromError(grpcErr)
		c.Assert(ok, Equals, true, Commentf("case=%s", tc.name))
		c.Assert(st.Code(), Equals, tc.expectedCode, Commentf("case=%s", tc.name))
		if tc.expectedCode == grpccodes.Aborted {
			// Keep the message text for managers that match it across gRPC.
			c.Assert(st.Message(), Matches, "(?s).*failed to reload NVMe device info during promoting phase.*", Commentf("case=%s", tc.name))
			c.Assert(st.Message(), Matches, "(?s).*"+ErrSwitchOverRestartRequired.Error()+".*", Commentf("case=%s", tc.name))
		}
	}
}

func (s *TestSuite) TestEngineFrontendLifecycleRPCsMapKnownErrors(c *C) {
	fmt.Println("Testing EngineFrontend lifecycle RPCs map precondition and unimplemented errors consistently")

	newServer := func(ef *EngineFrontend) *Server {
		return &Server{
			engineFrontendMap: map[string]*EngineFrontend{
				"ef-test": ef,
			},
			volumeHostLocks: map[string]*volumeHostLockEntry{},
		}
	}

	suspendPrecondition := NewEngineFrontend("ef-test", "engine-a", "vol-a", lhtypes.FrontendSPDKTCPBlockdev, 1024, 0, 0, make(chan interface{}, 1), nil)
	suspendPrecondition.State = lhtypes.InstanceStateRunning
	suspendPrecondition.isSwitchingOver = true

	_, err := newServer(suspendPrecondition).EngineFrontendSuspend(context.Background(), &spdkrpc.EngineFrontendSuspendRequest{Name: "ef-test"})
	st, ok := grpcstatus.FromError(err)
	c.Assert(ok, Equals, true)
	c.Assert(st.Code(), Equals, grpccodes.FailedPrecondition)

	resumeUnimplemented := NewEngineFrontend("ef-test", "engine-a", "vol-a", lhtypes.FrontendEmpty, 1024, 0, 0, make(chan interface{}, 1), nil)
	resumeUnimplemented.State = lhtypes.InstanceStateSuspended

	_, err = newServer(resumeUnimplemented).EngineFrontendResume(context.Background(), &spdkrpc.EngineFrontendResumeRequest{Name: "ef-test"})
	st, ok = grpcstatus.FromError(err)
	c.Assert(ok, Equals, true)
	c.Assert(st.Code(), Equals, grpccodes.Unimplemented)

	deletePrecondition := NewEngineFrontend("ef-test", "engine-a", "vol-a", lhtypes.FrontendSPDKTCPBlockdev, 1024, 0, 0, make(chan interface{}, 1), nil)
	deletePrecondition.isSwitchingOver = true

	_, err = newServer(deletePrecondition).EngineFrontendDelete(context.Background(), &spdkrpc.EngineFrontendDeleteRequest{Name: "ef-test"})
	st, ok = grpcstatus.FromError(err)
	c.Assert(ok, Equals, true)
	c.Assert(st.Code(), Equals, grpccodes.FailedPrecondition)

	// Delete while isCreating should also return FailedPrecondition
	deleteWhileCreating := NewEngineFrontend("ef-test", "engine-a", "vol-a", lhtypes.FrontendSPDKTCPBlockdev, 1024, 0, 0, make(chan interface{}, 1), nil)
	deleteWhileCreating.isCreating = true

	_, err = newServer(deleteWhileCreating).EngineFrontendDelete(context.Background(), &spdkrpc.EngineFrontendDeleteRequest{Name: "ef-test"})
	st, ok = grpcstatus.FromError(err)
	c.Assert(ok, Equals, true)
	c.Assert(st.Code(), Equals, grpccodes.FailedPrecondition)
}

func (s *TestSuite) TestEngineFrontendDeleteWaitsForVolumeHostLock(c *C) {
	ef := NewEngineFrontend("ef-test", "engine-a", "vol-a", lhtypes.FrontendEmpty, 1024, 0, 0, make(chan interface{}, 1), nil)
	srv := &Server{
		engineFrontendMap: map[string]*EngineFrontend{
			"ef-test": ef,
		},
		volumeHostLocks: map[string]*volumeHostLockEntry{},
	}

	// Pre-acquire the per-volume lock to simulate an ongoing operation.
	unlockVolumeHost := srv.acquireVolumeHostLock("vol-a")

	// Hold the server write lock as a scheduling barrier.
	// EngineFrontendDelete calls s.RLock() before acquireVolumeHostLock,
	// so the goroutine will block at s.RLock() until we release the
	// write lock, proving it has been scheduled and is inside Delete.
	srv.Lock()

	started := make(chan struct{})
	done := make(chan error, 1)
	go func() {
		close(started)
		_, err := srv.EngineFrontendDelete(context.Background(), &spdkrpc.EngineFrontendDeleteRequest{Name: "ef-test"})
		done <- err
	}()

	// Wait for the goroutine to be scheduled.
	<-started

	// Release the write lock so the goroutine proceeds past s.RLock().
	// It will then reach acquireVolumeHostLock and block on the mutex
	// (the only remaining blocking call before ef.Delete).
	srv.Unlock()
	runtime.Gosched()

	select {
	case err := <-done:
		c.Fatalf("delete should wait for the per-volume host lock, got early result: %v", err)
	case <-time.After(200 * time.Millisecond):
	}

	unlockVolumeHost()

	select {
	case err := <-done:
		c.Assert(err, IsNil)
	case <-time.After(time.Second):
		c.Fatal("delete did not resume after releasing the per-volume host lock")
	}
}

func (s *TestSuite) TestEngineFrontendCreateInvalidAddressDoesNotEvictPendingEf(c *C) {
	fmt.Println("Testing EngineFrontendCreate with invalid address does not evict a Pending frontend")

	updateCh := make(chan interface{}, 1)
	existing := NewEngineFrontend("ef-recovering", "engine-a", "vol-a", lhtypes.FrontendSPDKTCPNvmf, 1024, 0, 0, updateCh, nil)
	// State is Pending (the default from NewEngineFrontend), simulating an
	// in-progress async recovery.

	srv := &Server{
		engineFrontendMap: map[string]*EngineFrontend{
			"ef-recovering": existing,
		},
		volumeHostLocks: map[string]*volumeHostLockEntry{},
		updateChs: map[lhtypes.InstanceType]chan interface{}{
			lhtypes.InstanceTypeEngineFrontend: updateCh,
		},
	}

	// Use an un-bracketed IPv6 address that splitHostPort rejects.
	_, err := srv.EngineFrontendCreate(context.Background(), &spdkrpc.EngineFrontendCreateRequest{
		Name:          "ef-recovering",
		EngineName:    "engine-b",
		VolumeName:    "vol-a",
		Frontend:      lhtypes.FrontendSPDKTCPNvmf,
		SpecSize:      2048,
		TargetAddress: "2001:db8::1:9502",
	})
	c.Assert(err, NotNil)
	st, ok := grpcstatus.FromError(err)
	c.Assert(ok, Equals, true)
	c.Assert(st.Code(), Equals, grpccodes.InvalidArgument)

	// The existing Pending frontend must still be in the map, untouched.
	srv.RLock()
	ef := srv.engineFrontendMap["ef-recovering"]
	srv.RUnlock()
	c.Assert(ef, Equals, existing)
	c.Assert(ef.State, Equals, lhtypes.InstanceState(lhtypes.InstanceStatePending))
}

func (s *TestSuite) TestEngineFrontendCreateEvictsMultiplePendingRecoveries(c *C) {
	fmt.Println("Testing EngineFrontendCreate evicts both name and volume Pending recoveries in one request")

	updateCh := make(chan interface{}, 1)
	sameName := NewEngineFrontend("ef-new", "engine-old-name", "vol-old", lhtypes.FrontendSPDKTCPNvmf, 1024, 0, 0, updateCh, nil)
	sameName.metadataDir = "/tmp/name-recovery"
	sameVolume := NewEngineFrontend("ef-old-volume", "engine-old-volume", "vol-new", lhtypes.FrontendSPDKTCPNvmf, 1024, 0, 0, updateCh, nil)
	sameVolume.metadataDir = "/tmp/volume-recovery"

	srv := &Server{
		engineFrontendMap: map[string]*EngineFrontend{
			sameName.Name:   sameName,
			sameVolume.Name: sameVolume,
		},
		volumeHostLocks: map[string]*volumeHostLockEntry{},
		updateChs: map[lhtypes.InstanceType]chan interface{}{
			lhtypes.InstanceTypeEngineFrontend: updateCh,
		},
	}

	resp, err := srv.EngineFrontendCreate(context.Background(), &spdkrpc.EngineFrontendCreateRequest{
		Name:       "ef-new",
		EngineName: "engine-new",
		VolumeName: "vol-new",
		Frontend:   lhtypes.FrontendSPDKTCPNvmf,
		SpecSize:   2048,
	})
	c.Assert(err, IsNil)
	c.Assert(resp, NotNil)

	srv.RLock()
	created := srv.engineFrontendMap["ef-new"]
	_, sameVolumeStillMapped := srv.engineFrontendMap["ef-old-volume"]
	srv.RUnlock()

	c.Assert(created, NotNil)
	c.Assert(created, Not(Equals), sameName)
	c.Assert(created.VolumeName, Equals, "vol-new")
	c.Assert(sameVolumeStillMapped, Equals, false)

	sameName.RLock()
	c.Assert(sameName.State, Equals, lhtypes.InstanceState(lhtypes.InstanceStateTerminating))
	c.Assert(sameName.metadataDir, Equals, "/tmp/name-recovery")
	sameName.RUnlock()

	sameVolume.RLock()
	c.Assert(sameVolume.State, Equals, lhtypes.InstanceState(lhtypes.InstanceStateTerminating))
	c.Assert(sameVolume.metadataDir, Equals, "")
	sameVolume.RUnlock()
}
