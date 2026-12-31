package spdk

import (
	"context"
	"errors"
	"os"
	"strings"
	"sync"
	"time"

	"github.com/sirupsen/logrus"
	"google.golang.org/protobuf/types/known/emptypb"

	grpccodes "google.golang.org/grpc/codes"
	grpcstatus "google.golang.org/grpc/status"
	. "gopkg.in/check.v1"

	"github.com/longhorn/types/pkg/generated/spdkrpc"

	commonbitmap "github.com/longhorn/go-common-libs/bitmap"
	commonnet "github.com/longhorn/go-common-libs/net"
	spdkclient "github.com/longhorn/go-spdk-helper/pkg/spdk/client"
	spdktypes "github.com/longhorn/go-spdk-helper/pkg/spdk/types"

	"github.com/longhorn/longhorn-spdk-engine/pkg/types"
)

// setTestPodIP sets POD_IP to a valid address for a test that creates an
// engine frontend without a target address: EngineFrontendCreate then gets
// the pod IP and does not fail. It returns a function that restores the old
// value.
func setTestPodIP(c *C) (restore func()) {
	oldPodIP, hadPodIP := os.LookupEnv(commonnet.EnvPodIP)
	c.Assert(os.Setenv(commonnet.EnvPodIP, "192.0.2.10"), IsNil)
	return func() {
		if hadPodIP {
			c.Check(os.Setenv(commonnet.EnvPodIP, oldPodIP), IsNil)
		} else {
			c.Check(os.Unsetenv(commonnet.EnvPodIP), IsNil)
		}
	}
}

func (s *TestSuite) TestValidateAddressFamily(c *C) {
	testCases := []struct {
		name       string
		configured commonnet.IPFamily
		address    string
		wantErr    bool
	}{
		{
			name:       "ipv4 target with port",
			configured: commonnet.IPFamilyIPv4,
			address:    "192.0.2.10:4420",
		},
		{
			name:       "ipv6 target with port",
			configured: commonnet.IPFamilyIPv6,
			address:    "[2001:db8::10]:4420",
		},
		{
			name:       "ipv4 rejects ipv6 target",
			configured: commonnet.IPFamilyIPv4,
			address:    "[2001:db8::10]:4420",
			wantErr:    true,
		},
		{
			name:       "ipv6 rejects ipv4 target",
			configured: commonnet.IPFamilyIPv6,
			address:    "192.0.2.10:4420",
			wantErr:    true,
		},
		{
			name:       "unspecified accepts either target",
			configured: commonnet.IPFamilyUnspecified,
			address:    "[2001:db8::10]:4420",
		},
		{
			name:       "empty address is accepted",
			configured: commonnet.IPFamilyIPv4,
			address:    "",
		},
	}

	for _, tc := range testCases {
		c.Logf("testing validateAddressFamily.%s", tc.name)
		err := validateAddressFamily(tc.address, tc.configured)
		if tc.wantErr {
			c.Assert(err, NotNil, Commentf("Test case '%s': expected error", tc.name))
		} else {
			c.Assert(err, IsNil, Commentf("Test case '%s': unexpected error", tc.name))
		}
	}
}

// A new replica must get the IP family of the server. The lvstore lookup hook
// replaces the SPDK call of isLvsExist.
func (s *TestSuite) TestNewReplicaUsesServerIPFamily(c *C) {
	origGetLvstore := serverBdevLvolGetLvstore
	defer func() { serverBdevLvolGetLvstore = origGetLvstore }()
	serverBdevLvolGetLvstore = func(cli *spdkclient.Client, lvsName, uuid string) ([]spdktypes.LvstoreInfo, error) {
		return []spdktypes.LvstoreInfo{{Name: "disk-a", UUID: "uuid-a"}}, nil
	}

	serverFamily := commonnet.IPFamilyIPv6
	server := &Server{
		ctx:        context.Background(),
		ipFamily:   serverFamily,
		replicaMap: map[string]*Replica{},
		updateChs: map[types.InstanceType]chan any{
			types.InstanceTypeReplica: make(chan any, 1),
		},
	}

	replica, err := server.newReplica(&spdkrpc.ReplicaCreateRequest{
		Name:     "r1",
		LvsName:  "disk-a",
		LvsUuid:  "uuid-a",
		SpecSize: 1 << 20,
	})
	c.Assert(err, IsNil)
	c.Assert(replica, NotNil)
	c.Assert(replica.ipFamily, Equals, serverFamily)
}

// TestAddUncachedLvolObjects makes sure that the verify loop gives the
// server's IP family to the replicas and shards that it creates from lvols
// with no cache record.
func (s *TestSuite) TestAddUncachedLvolObjects(c *C) {
	serverFamily := commonnet.IPFamilyIPv6
	const (
		lvsName     = "disk"
		lvsUUID     = "disk-uuid"
		replicaName = "volume-r-0123abcd"
		volumeName  = "volume"
		slotIndex   = uint32(0)
	)
	shardLvolName := GetShardLvolName(volumeName, slotIndex)
	shardName := GetShardName(volumeName, slotIndex)

	newLvolBdev := func(lvolName string) *spdktypes.BdevInfo {
		return &spdktypes.BdevInfo{
			BdevInfoBasic: spdktypes.BdevInfoBasic{
				Name:      lvolName + "-bdev-uuid",
				Aliases:   []string{spdktypes.GetLvolAlias(lvsName, lvolName)},
				BlockSize: 512,
				NumBlocks: 2048,
				UUID:      lvolName + "-bdev-uuid",
			},
			DriverSpecific: &spdktypes.BdevDriverSpecific{
				Lvol: &spdktypes.BdevDriverSpecificLvol{LvolStoreUUID: lvsUUID},
			},
		}
	}
	bdevLvolMap := map[string]*spdktypes.BdevInfo{
		replicaName:   newLvolBdev(replicaName),
		shardLvolName: newLvolBdev(shardLvolName),
	}
	// A snapshot lvol without clones is not reported as a snapshot after the lvstore is reloaded. Its snapshot name
	// looks like a replica name.
	snapLvolName := GetReplicaSnapshotLvolName(replicaName, "snap1")
	childlessSnapLvolName := GetReplicaSnapshotLvolName(replicaName, "snap2-r-12345678")
	bdevLvolMap[snapLvolName] = newLvolBdev(snapLvolName)
	bdevLvolMap[snapLvolName].DriverSpecific.Lvol.Snapshot = true
	bdevLvolMap[childlessSnapLvolName] = newLvolBdev(childlessSnapLvolName)
	lvsUUIDNameMap := map[string]string{lvsUUID: lvsName}
	lvolList := []spdktypes.LvolInfo{}
	for lvolName := range bdevLvolMap {
		lvol := spdktypes.LvolInfo{Name: lvolName}
		lvol.Lvs.UUID = lvsUUID
		lvolList = append(lvolList, lvol)
	}

	server := &Server{
		ctx:      context.Background(),
		ipFamily: serverFamily,
		updateChs: map[types.InstanceType]chan any{
			types.InstanceTypeReplica: make(chan any, 1),
			types.InstanceTypeShard:   make(chan any, 1),
		},
	}
	// spdkClient stays nil: replica and shard lvols must not cause SPDK calls.
	state := &verifyState{
		replicaMap:        map[string]*Replica{},
		replicaMapForSync: map[string]*Replica{},
		shardMap:          map[string]*Shard{},
		shardMapForSync:   map[string]*Shard{},
		backingImageMap:   map[string]*BackingImage{},
	}

	server.addUncachedLvolObjects(state, bdevLvolMap, lvsUUIDNameMap, lvolList)

	replica := state.replicaMap[replicaName]
	c.Assert(replica, NotNil, Commentf("replica %q was not created; replicaMap = %v", replicaName, state.replicaMap))
	c.Assert(replica.ipFamily, Equals, serverFamily, Commentf("unexpected rebuilt replica family"))
	c.Assert(state.replicaMapForSync[replicaName] == replica, Equals, true,
		Commentf("replica %q is not in replicaMapForSync", replicaName))
	c.Assert(len(state.replicaMap), Equals, 1, Commentf("unexpected replicas in replicaMap = %v", state.replicaMap))

	shard := state.shardMap[shardName]
	c.Assert(shard, NotNil, Commentf("shard %q was not created; shardMap = %v", shardName, state.shardMap))
	c.Assert(shard.ipFamily, Equals, serverFamily, Commentf("unexpected rebuilt shard family"))
	c.Assert(state.shardMapForSync[shardName] == shard, Equals, true,
		Commentf("shard %q is not in shardMapForSync", shardName))
}

func (s *TestSuite) TestIsReplicaSnapshotBdevLvol(c *C) {
	newLvolBdev := func(lvsUUID string) *spdktypes.BdevInfo {
		return &spdktypes.BdevInfo{
			DriverSpecific: &spdktypes.BdevDriverSpecific{
				Lvol: &spdktypes.BdevDriverSpecificLvol{LvolStoreUUID: lvsUUID},
			},
		}
	}
	replicaMap := map[string]*Replica{
		// A replica without the head bdev, e.g. during a snapshot revert
		"vol-r-11111111": {LvsUUID: "disk-uuid"},
		// A replica in another lvstore
		"vol-r-66666666": {LvsUUID: "other-disk-uuid"},
		// A replica that does not know its lvstore UUID yet
		"vol-r-77777777": {},
	}
	newLvol := func(name, lvsUUID string, isDegraded bool) spdktypes.LvolInfo {
		lvol := spdktypes.LvolInfo{Name: name, IsDegraded: isDegraded}
		lvol.Lvs.UUID = lvsUUID
		return lvol
	}
	lvolList := []spdktypes.LvolInfo{
		newLvol("vol-r-22222222", "disk-uuid", false),
		// The head of the replica is in another lvstore
		newLvol("vol-r-33333333", "other-disk-uuid", false),
		// A degraded head, e.g. the one left by an interrupted rebuilding, has no bdev
		newLvol("vol-r-55555555", "disk-uuid", true),
	}

	testCases := []struct {
		lvolName       string
		isDiskCreating bool
		expected       bool
	}{
		// A snapshot lvol of a replica that has a record
		{"vol-r-11111111-snap-snap2-r-12345678", false, true},
		{"vol-r-77777777-snap-snap2-r-12345678", false, true},
		// The replica that has a record is in another lvstore, so the lvol is the replica head of another volume
		{"vol-r-66666666-snap-snap2-r-12345678", false, false},
		// A snapshot lvol of a replica that has a head lvol
		{"vol-r-22222222-snap-snap2-r-12345678", false, true},
		{"vol-r-55555555-snap-snap2-r-12345678", false, true},
		// The replica has neither a record nor a head lvol in the lvstore
		{"vol-r-33333333-snap-snap2-r-12345678", false, false},
		{"vol-r-44444444-snap-snap2-r-12345678", false, false},
		// A replica head
		{"vol-r-11111111", false, false},
		{"vol-r-44444444", false, false},
		{"vol-snap-b-r-12345678", false, false},
		// The replica head may not be listed yet while a disk is being created
		{"vol-r-44444444-snap-snap2-r-12345678", true, true},
		{"vol-r-44444444", true, false},
		{"vol-snap-b-r-12345678", true, false},
	}
	for _, tc := range testCases {
		state := &verifyState{replicaMap: replicaMap, isDiskCreating: tc.isDiskCreating}
		result := isReplicaSnapshotBdevLvol(tc.lvolName, newLvolBdev("disk-uuid"), state, lvolList)
		c.Assert(result, Equals, tc.expected, Commentf("lvol %s, isDiskCreating %v", tc.lvolName, tc.isDiskCreating))
	}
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
		// A clone entrypoint lvol whose snapshot name ends with the rebuilding suffix
		{"vol-r-aaaaaaaa-clone-ep-x-r-bbbbbbbb-rebuilding", false},
	}
	for _, tc := range testCases {
		c.Assert(isOrphanRebuildingLvol(tc.lvolName, replicaMap, bdevLvolMap), Equals, tc.expected, Commentf("lvol %v", tc.lvolName))
	}
}

func (s *TestSuite) TestBuildDiskLvsUUIDMap(c *C) {
	newBdev := func(name string, productName spdktypes.BdevProductName, driverSpecific *spdktypes.BdevDriverSpecific) spdktypes.BdevInfo {
		return spdktypes.BdevInfo{
			BdevInfoBasic:  spdktypes.BdevInfoBasic{Name: name, ProductName: productName},
			DriverSpecific: driverSpecific,
		}
	}
	bdevList := []spdktypes.BdevInfo{
		newBdev("disk", spdktypes.BdevProductNameAio, &spdktypes.BdevDriverSpecific{Aio: &spdktypes.BdevDriverSpecificAio{}}),
		newBdev("data-lvs", spdktypes.BdevProductNameAio, &spdktypes.BdevDriverSpecific{Aio: &spdktypes.BdevDriverSpecificAio{}}),
		newBdev("virtio-disk", spdktypes.BdevProductNameVirtioBlk, &spdktypes.BdevDriverSpecific{}),
		newBdev(GetShardGroupEcBdevName("vol"), spdktypes.BdevProductNameEc, &spdktypes.BdevDriverSpecific{Ec: &spdktypes.BdevEcInfo{}}),
	}
	lvsList := []spdktypes.LvstoreInfo{
		{UUID: "disk-uuid", Name: "disk", BaseBdev: "disk"},
		// A disk whose name looks like the lvstore name of a shard group
		{UUID: "data-lvs-uuid", Name: "data-lvs", BaseBdev: "data-lvs"},
		{UUID: "virtio-disk-uuid", Name: "virtio-disk", BaseBdev: "virtio-disk"},
		{UUID: "shard-group-uuid", Name: GetShardGroupLvsName("vol"), BaseBdev: GetShardGroupEcBdevName("vol")},
		// The base bdev was created after the bdevs were listed
		{UUID: "unknown-uuid", Name: GetShardGroupLvsName("vol2"), BaseBdev: GetShardGroupEcBdevName("vol2")},
	}
	c.Assert(buildDiskLvsUUIDMap(bdevList, lvsList), DeepEquals, map[string]bool{
		"disk-uuid":        true,
		"data-lvs-uuid":    true,
		"virtio-disk-uuid": true,
	})
}

func (s *TestSuite) TestIsReplicaHeadLvol(c *C) {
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
		{Name: "vol-r-ffffffff-snap-x-r-iiiiiiii"},
		// The replica of a volume whose name contains the snapshot infix, and an unrelated lvol in another lvstore
		{Name: "vol-r-gggggggg-snap-z-r-hhhhhhhh", IsDegraded: true},
		{Name: "vol-r-gggggggg"},
	}
	lvolList[len(lvolList)-1].Lvs.UUID = "another-lvstore"
	expected := map[string]bool{
		"vol-r-aaaaaaaa":                   true,
		"vol-r-dddddddd-snap-z-r-eeeeeeee": true,
		"vol-r-ffffffff":                   true,
		"vol-r-gggggggg-snap-z-r-hhhhhhhh": true,
		"vol-r-gggggggg":                   true,
	}
	for idx := range lvolList {
		c.Assert(isReplicaHeadLvol(&lvolList[idx], lvolList), Equals, expected[lvolList[idx].Name], Commentf("lvol %+v", lvolList[idx]))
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
		{Name: "vol-r-44444444-snap-snap1", IsSnapshot: true},
		// The snapshot lvols of a shard group are named by the user
		{Name: "vol-r-55555555-snap-snap1", IsSnapshot: true},
		{Name: "vol-r-66666666", IsDegraded: true},
	}
	diskLvsUUIDMap := map[string]bool{"disk-uuid": true}
	for idx := range lvolList {
		lvolList[idx].Lvs.UUID = "disk-uuid"
		if idx >= len(lvolList)-2 {
			lvolList[idx].Lvs.UUID = "shard-group-uuid"
		}
	}
	server := &Server{ctx: context.Background()}

	// The lvols of a disk being created may not be all listed
	state := &verifyState{
		replicaMap:         map[string]*Replica{},
		replicaMapForSync:  map[string]*Replica{},
		replicaCreatingMap: map[string]struct{}{"vol-r-44444444": {}},
		isDiskCreating:     true,
	}
	server.detectReplicasWithoutHeadBdev(state, lvolList, diskLvsUUIDMap)
	c.Assert(len(state.replicaMap), Equals, 0)
	c.Assert(len(state.replicaMapForSync), Equals, 0)

	// The lvols of vol-r-44444444 belong to the ongoing ReplicaCreate
	state.isDiskCreating = false
	server.detectReplicasWithoutHeadBdev(state, lvolList, diskLvsUUIDMap)
	c.Assert(len(state.replicaMap), Equals, 2)
	c.Assert(len(state.replicaMapForSync), Equals, 2)
	c.Assert(state.replicaMap["vol-r-11111111"], NotNil)
	c.Assert(state.replicaMap["vol-r-22222222"], NotNil)

	// The head bdevs show up later. Detect the failed replica again, but keep the one that has been created since then.
	failedReplica, createdReplica := state.replicaMap["vol-r-11111111"], state.replicaMap["vol-r-22222222"]
	failedReplica.State = types.InstanceStateError
	createdReplica.State = types.InstanceStateError
	createdReplica.detectedWithoutHead = false
	bdevLvolMap := map[string]*spdktypes.BdevInfo{}
	for _, name := range []string{failedReplica.Name, createdReplica.Name} {
		bdevLvolMap[name] = &spdktypes.BdevInfo{
			BdevInfoBasic:  spdktypes.BdevInfoBasic{Aliases: []string{"disk/" + name}},
			DriverSpecific: &spdktypes.BdevDriverSpecific{Lvol: &spdktypes.BdevDriverSpecificLvol{}},
		}
	}
	server.addUncachedLvolObjects(state, bdevLvolMap, map[string]string{}, nil)
	c.Assert(state.replicaMap[failedReplica.Name], Not(Equals), failedReplica)
	c.Assert(state.replicaMap[failedReplica.Name].State, Equals, types.InstanceState(types.InstanceStatePending))
	c.Assert(state.replicaMapForSync[failedReplica.Name], Equals, state.replicaMap[failedReplica.Name])
	c.Assert(state.replicaMap[createdReplica.Name], Equals, createdReplica)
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

// warningRecorder records the messages of the logrus warnings.
type warningRecorder struct {
	messages []string
}

func (h *warningRecorder) Levels() []logrus.Level {
	return []logrus.Level{logrus.WarnLevel}
}

func (h *warningRecorder) Fire(entry *logrus.Entry) error {
	h.messages = append(h.messages, entry.Message)
	return nil
}

// TestRecoverEngineFrontendsIPFamily persists an NVMe-oF engine frontend
// record and recovers it with recoverEngineFrontends. A target or path
// address of the other family only causes a warning: the recovery keeps the
// persisted target address, and the frontend becomes running.
func (s *TestSuite) TestRecoverEngineFrontendsIPFamily(c *C) {
	testCases := map[string]struct {
		serverFamily commonnet.IPFamily
		targetIP     string
		pathIP       string
		wantWarnings []string
	}{
		"same-family addresses cause no warning": {
			serverFamily: commonnet.IPFamilyIPv4,
			targetIP:     "192.0.2.20",
			pathIP:       "192.0.2.21",
		},
		"other-family target and path addresses cause warnings": {
			serverFamily: commonnet.IPFamilyIPv4,
			targetIP:     "2001:db8::20",
			pathIP:       "2001:db8::21",
			wantWarnings: []string{
				`persisted target address "2001:db8::20"`,
				`persisted path address "2001:db8::21"`,
			},
		},
		"other-family target address causes one warning": {
			serverFamily: commonnet.IPFamilyIPv4,
			targetIP:     "2001:db8::20",
			pathIP:       "192.0.2.21",
			wantWarnings: []string{
				`persisted target address "2001:db8::20"`,
			},
		},
		"other-family path address equal to the target causes one warning": {
			serverFamily: commonnet.IPFamilyIPv4,
			targetIP:     "2001:db8::20",
			pathIP:       "2001:db8::20",
			wantWarnings: []string{
				`persisted target address "2001:db8::20"`,
			},
		},
		"other-family path address causes one warning": {
			serverFamily: commonnet.IPFamilyIPv4,
			targetIP:     "192.0.2.20",
			pathIP:       "2001:db8::21",
			wantWarnings: []string{
				`persisted path address "2001:db8::21"`,
			},
		},
	}

	for name, tc := range testCases {
		comment := Commentf("test case: %s", name)

		metadataDir := c.MkDir()
		record := NewEngineFrontend("ef-a", "engine-a", "vol-a", types.FrontendSPDKTCPNvmf, 1<<20, 0, 0, make(chan any, 1), nil)
		record.NvmeTcpFrontend.TargetIP = tc.targetIP
		record.NvmeTcpFrontend.TargetPort = 20001
		record.NvmeTCPPathMap = map[string]*NvmeTCPPath{
			getNvmeTCPPathAddress(tc.pathIP, 20002): {
				TargetIP:   tc.pathIP,
				TargetPort: 20002,
				EngineName: "engine-b",
			},
		}
		c.Assert(saveEngineFrontendRecord(metadataDir, record), IsNil, comment)

		srv := &Server{
			ipFamily:          tc.serverFamily,
			metadataDir:       metadataDir,
			engineFrontendMap: map[string]*EngineFrontend{},
			volumeHostLocks:   map[string]*volumeHostLockEntry{},
			updateChs: map[types.InstanceType]chan any{
				types.InstanceTypeEngineFrontend: make(chan any, 10),
			},
		}

		recorder := &warningRecorder{}
		logger := logrus.StandardLogger()
		func() {
			origHooks := logger.ReplaceHooks(logrus.LevelHooks{})
			defer logger.ReplaceHooks(origHooks)
			logger.AddHook(recorder)
			srv.recoverEngineFrontends(context.Background())
		}()

		c.Assert(len(recorder.messages), Equals, len(tc.wantWarnings), Commentf("test case: %s: warnings %q", name, recorder.messages))
		for i, want := range tc.wantWarnings {
			c.Assert(strings.Contains(recorder.messages[i], want), Equals, true,
				Commentf("test case: %s: warning %q does not contain %q", name, recorder.messages[i], want))
		}

		ef := srv.engineFrontendMap["ef-a"]
		c.Assert(ef, NotNil, comment)
		c.Assert(ef.State, Equals, types.InstanceState(types.InstanceStateRunning), comment)
		c.Assert(ef.EngineIP, Equals, tc.targetIP, comment)
		c.Assert(ef.NvmeTcpFrontend.TargetIP, Equals, tc.targetIP, comment)
	}
}

const (
	createRaceLvsName = "disk"
	createRaceLvsUUID = "disk-uuid"
)

// newCreateRaceServer returns a server that has no replica and no shard.
func newCreateRaceServer() *Server {
	return &Server{
		ctx:             context.Background(),
		replicaMap:      map[string]*Replica{},
		shardMap:        map[string]*Shard{},
		shardGroupMap:   map[string]*ShardGroup{},
		backingImageMap: map[string]*BackingImage{},
		updateChs: map[types.InstanceType]chan any{
			types.InstanceTypeReplica: make(chan any, 1),
			types.InstanceTypeShard:   make(chan any, 1),
		},
	}
}

// stubCreateRaceLvstore makes the lvstore lookup of the server find the test
// lvstore. The caller must call the returned function to restore the hook.
func stubCreateRaceLvstore() (restore func()) {
	orig := serverBdevLvolGetLvstore
	serverBdevLvolGetLvstore = func(cli *spdkclient.Client, lvsName, uuid string) ([]spdktypes.LvstoreInfo, error) {
		return []spdktypes.LvstoreInfo{{Name: createRaceLvsName, UUID: createRaceLvsUUID}}, nil
	}
	return func() { serverBdevLvolGetLvstore = orig }
}

// captureVerifyState is the first step of verify().
func captureVerifyState(server *Server) *verifyState {
	server.Lock()
	defer server.Unlock()
	return server.newVerifyState()
}

// verifyWithLvol runs the steps of verify() that build and apply the maps. It
// uses a spdk_tgt that has the lvol lvolName only. It returns the result of
// applyVerifiedState.
func verifyWithLvol(server *Server, state *verifyState, lvolName string) (applied bool) {
	bdevLvolMap := map[string]*spdktypes.BdevInfo{
		lvolName: {
			BdevInfoBasic: spdktypes.BdevInfoBasic{
				Name:      lvolName + "-bdev-uuid",
				Aliases:   []string{spdktypes.GetLvolAlias(createRaceLvsName, lvolName)},
				BlockSize: 512,
				NumBlocks: 2048,
				UUID:      lvolName + "-bdev-uuid",
			},
			DriverSpecific: &spdktypes.BdevDriverSpecific{
				Lvol: &spdktypes.BdevDriverSpecificLvol{LvolStoreUUID: createRaceLvsUUID},
			},
		},
	}
	server.addUncachedLvolObjects(state, bdevLvolMap, map[string]string{createRaceLvsUUID: createRaceLvsName}, nil)
	return server.applyVerifiedState(state)
}

var verifyDuringCreateTestCases = []struct {
	name string
	// verifyStartsFirst makes verify() capture its state before the creation
	// starts. Otherwise it captures the state while the creation is in flight.
	verifyStartsFirst bool
	expectApplied     bool
}{
	{
		name:              "verify starts while the creation is in flight",
		verifyStartsFirst: false,
		expectApplied:     true,
	},
	{
		name:              "verify starts before the creation and ends while it is in flight",
		verifyStartsFirst: true,
		expectApplied:     false,
	},
}

// TestVerifyDuringReplicaCreate covers longhorn/longhorn-14899. The head lvol
// of a new replica is in SPDK before ReplicaCreate returns. A verify() that
// runs in between must not put its own pending Replica for that lvol in
// replicaMap, because longhorn-manager marks a pending replica as failed.
func (s *TestSuite) TestVerifyDuringReplicaCreate(c *C) {
	const replicaName = "volume-r-0123abcd"

	defer stubCreateRaceLvstore()()
	origReplicaCreate := serverReplicaCreate
	defer func() { serverReplicaCreate = origReplicaCreate }()

	for _, tc := range verifyDuringCreateTestCases {
		func() {
			headCreated := make(chan struct{})
			release := make(chan struct{})
			releaseCreate := sync.OnceFunc(func() { close(release) })
			defer releaseCreate()

			// The head lvol exists from the moment the hook is called, and the
			// creation stays in flight until release is closed.
			serverReplicaCreate = func(r *Replica, cli *spdkclient.Client, portCount int32, portAllocator *commonbitmap.Bitmap, backingImage *BackingImage) (*spdkrpc.Replica, error) {
				close(headCreated)
				<-release
				r.Lock()
				r.State = types.InstanceStateRunning
				r.Unlock()
				return &spdkrpc.Replica{Name: r.Name, State: types.InstanceStateRunning}, nil
			}

			server := newCreateRaceServer()

			var state *verifyState
			if tc.verifyStartsFirst {
				state = captureVerifyState(server)
			}

			done := make(chan error, 1)
			go func() {
				_, err := server.ReplicaCreate(context.Background(), &spdkrpc.ReplicaCreateRequest{
					Name:     replicaName,
					LvsName:  createRaceLvsName,
					LvsUuid:  createRaceLvsUUID,
					SpecSize: 1 << 20,
				})
				done <- err
			}()
			select {
			case <-headCreated:
			case err := <-done:
				c.Fatalf("Test case '%s': ReplicaCreate returned before the creation started: %v", tc.name, err)
			}

			if !tc.verifyStartsFirst {
				state = captureVerifyState(server)
			}
			applied := verifyWithLvol(server, state, replicaName)
			c.Assert(applied, Equals, tc.expectApplied, Commentf("Test case '%s': unexpected applyVerifiedState result", tc.name))

			// longhorn-manager reads the replicas with ReplicaList.
			list, err := server.ReplicaList(context.Background(), &emptypb.Empty{})
			c.Assert(err, IsNil, Commentf("Test case '%s'", tc.name))
			c.Assert(list.Replicas[replicaName], IsNil,
				Commentf("Test case '%s': verify put its own replica in replicaMap while the creation is in flight", tc.name))

			releaseCreate()
			c.Assert(<-done, IsNil, Commentf("Test case '%s': ReplicaCreate failed", tc.name))

			server.RLock()
			created := server.replicaMap[replicaName]
			creatingCount := len(server.replicaCreatingMap)
			server.RUnlock()
			c.Assert(created, NotNil, Commentf("Test case '%s': the created replica is not in replicaMap", tc.name))
			c.Assert(created.State, Equals, types.InstanceState(types.InstanceStateRunning), Commentf("Test case '%s'", tc.name))
			c.Assert(creatingCount, Equals, 0, Commentf("Test case '%s': the creating record was not removed", tc.name))

			// The next verify keeps the created replica.
			applied = verifyWithLvol(server, captureVerifyState(server), replicaName)
			c.Assert(applied, Equals, true, Commentf("Test case '%s': the verify after the creation was skipped", tc.name))
			server.RLock()
			kept := server.replicaMap[replicaName]
			server.RUnlock()
			c.Assert(kept == created, Equals, true, Commentf("Test case '%s': the verify after the creation replaced the replica", tc.name))
		}()
	}
}

// TestReplicaCreateRemovesCreatingRecordOnFailure checks that a failed
// ReplicaCreate does not leave a creating record. With a leftover record,
// verify() would never pick up the lvols of that replica again.
func (s *TestSuite) TestReplicaCreateRemovesCreatingRecordOnFailure(c *C) {
	const replicaName = "volume-r-0123abcd"

	createErr := errors.New("injected creation failure")

	testCases := []struct {
		name             string
		lvstoreErr       error
		backingImageName string
		createErr        error
		expectCode       grpccodes.Code
		expectErr        error
		// expectInMap pins the existing behavior: ReplicaCreate puts the replica
		// in replicaMap even when the creation fails.
		expectInMap bool
	}{
		{
			name:        "lvstore lookup fails",
			lvstoreErr:  errors.New("injected lvstore failure"),
			expectCode:  grpccodes.Unknown,
			expectInMap: false,
		},
		{
			name:             "backing image is missing",
			backingImageName: "missing-backing-image",
			expectCode:       grpccodes.NotFound,
			expectInMap:      true,
		},
		{
			name:        "creation fails",
			createErr:   createErr,
			expectCode:  grpccodes.Unknown,
			expectErr:   createErr,
			expectInMap: true,
		},
	}

	origGetLvstore := serverBdevLvolGetLvstore
	defer func() { serverBdevLvolGetLvstore = origGetLvstore }()
	origReplicaCreate := serverReplicaCreate
	defer func() { serverReplicaCreate = origReplicaCreate }()

	for _, tc := range testCases {
		serverBdevLvolGetLvstore = func(cli *spdkclient.Client, lvsName, uuid string) ([]spdktypes.LvstoreInfo, error) {
			if tc.lvstoreErr != nil {
				return nil, tc.lvstoreErr
			}
			return []spdktypes.LvstoreInfo{{Name: createRaceLvsName, UUID: createRaceLvsUUID}}, nil
		}
		serverReplicaCreate = func(r *Replica, cli *spdkclient.Client, portCount int32, portAllocator *commonbitmap.Bitmap, backingImage *BackingImage) (*spdkrpc.Replica, error) {
			return nil, tc.createErr
		}

		server := newCreateRaceServer()

		_, err := server.ReplicaCreate(context.Background(), &spdkrpc.ReplicaCreateRequest{
			Name:             replicaName,
			LvsName:          createRaceLvsName,
			LvsUuid:          createRaceLvsUUID,
			SpecSize:         1 << 20,
			BackingImageName: tc.backingImageName,
		})
		c.Assert(err, NotNil, Commentf("Test case '%s': expected error", tc.name))
		c.Assert(grpcstatus.Code(err), Equals, tc.expectCode, Commentf("Test case '%s': unexpected error %v", tc.name, err))
		if tc.expectErr != nil {
			c.Assert(errors.Is(err, tc.expectErr), Equals, true, Commentf("Test case '%s': unexpected error %v", tc.name, err))
		}

		server.RLock()
		_, inMap := server.replicaMap[replicaName]
		creatingCount := len(server.replicaCreatingMap)
		server.RUnlock()
		c.Assert(creatingCount, Equals, 0, Commentf("Test case '%s': the creating record was not removed", tc.name))
		c.Assert(inMap, Equals, tc.expectInMap, Commentf("Test case '%s': unexpected replicaMap content", tc.name))

		// Without a record, verify() picks up the lvol of the replica as before.
		if !tc.expectInMap {
			applied := verifyWithLvol(server, captureVerifyState(server), replicaName)
			c.Assert(applied, Equals, true, Commentf("Test case '%s'", tc.name))
			server.RLock()
			_, inMap = server.replicaMap[replicaName]
			server.RUnlock()
			c.Assert(inMap, Equals, true, Commentf("Test case '%s': verify did not pick up the replica lvol", tc.name))
		}
	}
}

// TestVerifyDuringShardCreate is TestVerifyDuringReplicaCreate for a shard:
// ShardCreate and verify() have the same race on the shard lvol.
func (s *TestSuite) TestVerifyDuringShardCreate(c *C) {
	const (
		volumeName = "volume"
		slotIndex  = uint32(0)
	)
	shardName := GetShardName(volumeName, slotIndex)
	shardLvolName := GetShardLvolName(volumeName, slotIndex)

	defer stubCreateRaceLvstore()()
	origShardCreate := serverShardCreate
	defer func() { serverShardCreate = origShardCreate }()

	for _, tc := range verifyDuringCreateTestCases {
		func() {
			lvolCreated := make(chan struct{})
			release := make(chan struct{})
			releaseCreate := sync.OnceFunc(func() { close(release) })
			defer releaseCreate()

			serverShardCreate = func(shard *Shard, cli *spdkclient.Client, portAllocator *commonbitmap.Bitmap) (*spdkrpc.Shard, error) {
				close(lvolCreated)
				<-release
				shard.Lock()
				shard.State = types.InstanceStateRunning
				shard.Unlock()
				return &spdkrpc.Shard{Name: shard.Name}, nil
			}

			server := newCreateRaceServer()

			var state *verifyState
			if tc.verifyStartsFirst {
				state = captureVerifyState(server)
			}

			done := make(chan error, 1)
			go func() {
				_, err := server.ShardCreate(context.Background(), &spdkrpc.ShardCreateRequest{
					VolumeName: volumeName,
					SlotIndex:  slotIndex,
					SizeBytes:  1 << 20,
					LvsName:    createRaceLvsName,
					LvsUuid:    createRaceLvsUUID,
				})
				done <- err
			}()
			select {
			case <-lvolCreated:
			case err := <-done:
				c.Fatalf("Test case '%s': ShardCreate returned before the creation started: %v", tc.name, err)
			}

			if !tc.verifyStartsFirst {
				state = captureVerifyState(server)
			}
			applied := verifyWithLvol(server, state, shardLvolName)
			c.Assert(applied, Equals, tc.expectApplied, Commentf("Test case '%s': unexpected applyVerifiedState result", tc.name))

			list, err := server.ShardList(context.Background(), &emptypb.Empty{})
			c.Assert(err, IsNil, Commentf("Test case '%s'", tc.name))
			c.Assert(list.Shards[shardName], IsNil,
				Commentf("Test case '%s': verify put its own shard in shardMap while the creation is in flight", tc.name))

			releaseCreate()
			c.Assert(<-done, IsNil, Commentf("Test case '%s': ShardCreate failed", tc.name))

			server.RLock()
			created := server.shardMap[shardName]
			creatingCount := len(server.shardCreatingMap)
			server.RUnlock()
			c.Assert(created, NotNil, Commentf("Test case '%s': the created shard is not in shardMap", tc.name))
			c.Assert(created.State, Equals, types.InstanceState(types.InstanceStateRunning), Commentf("Test case '%s'", tc.name))
			c.Assert(creatingCount, Equals, 0, Commentf("Test case '%s': the creating record was not removed", tc.name))

			// The next verify keeps the created shard.
			applied = verifyWithLvol(server, captureVerifyState(server), shardLvolName)
			c.Assert(applied, Equals, true, Commentf("Test case '%s': the verify after the creation was skipped", tc.name))
			server.RLock()
			kept := server.shardMap[shardName]
			server.RUnlock()
			c.Assert(kept == created, Equals, true, Commentf("Test case '%s': the verify after the creation replaced the shard", tc.name))
		}()
	}
}

// TestShardCreateRemovesCreatingRecordOnFailure checks that a failed
// ShardCreate does not leave a creating record.
func (s *TestSuite) TestShardCreateRemovesCreatingRecordOnFailure(c *C) {
	createErr := errors.New("injected creation failure")

	defer stubCreateRaceLvstore()()
	origShardCreate := serverShardCreate
	defer func() { serverShardCreate = origShardCreate }()
	serverShardCreate = func(shard *Shard, cli *spdkclient.Client, portAllocator *commonbitmap.Bitmap) (*spdkrpc.Shard, error) {
		return nil, createErr
	}

	server := newCreateRaceServer()

	_, err := server.ShardCreate(context.Background(), &spdkrpc.ShardCreateRequest{
		VolumeName: "volume",
		SlotIndex:  0,
		SizeBytes:  1 << 20,
		LvsName:    createRaceLvsName,
		LvsUuid:    createRaceLvsUUID,
	})
	c.Assert(errors.Is(err, createErr), Equals, true, Commentf("unexpected error %v", err))

	server.RLock()
	defer server.RUnlock()
	c.Assert(len(server.shardCreatingMap), Equals, 0, Commentf("the creating record was not removed"))
	// ShardCreate puts the shard in shardMap even when the creation fails.
	c.Assert(server.shardMap[GetShardName("volume", 0)], NotNil)
}

// A second ShardCreate for the same shard, sent while the first one is still
// running, must be rejected. If it ran, it would fail on the lvol the first
// one already made, and then store its Error record over the running one.
func (s *TestSuite) TestShardCreateRejectsConcurrentCreate(c *C) {
	defer stubCreateRaceLvstore()()
	origShardCreate := serverShardCreate
	defer func() { serverShardCreate = origShardCreate }()

	var (
		mu    sync.Mutex
		calls int
	)
	entered := make(chan struct{})
	release := make(chan struct{})
	releaseCreate := sync.OnceFunc(func() { close(release) })
	defer releaseCreate()
	serverShardCreate = func(shard *Shard, cli *spdkclient.Client, portAllocator *commonbitmap.Bitmap) (*spdkrpc.Shard, error) {
		mu.Lock()
		calls++
		first := calls == 1
		mu.Unlock()
		if first {
			close(entered)
			select {
			case <-release:
			case <-time.After(5 * time.Second):
				return nil, errors.New("timed out waiting for release")
			}
		}
		shard.Lock()
		shard.State = types.InstanceStateRunning
		shard.Unlock()
		return ServiceShardToProtoShard(shard), nil
	}

	server := newCreateRaceServer()
	newReq := func() *spdkrpc.ShardCreateRequest {
		return &spdkrpc.ShardCreateRequest{
			VolumeName: "volume",
			SlotIndex:  0,
			SizeBytes:  1 << 20,
			LvsName:    createRaceLvsName,
			LvsUuid:    createRaceLvsUUID,
		}
	}

	done := make(chan error, 1)
	go func() {
		_, err := server.ShardCreate(context.Background(), newReq())
		done <- err
	}()
	select {
	case <-entered:
	case err := <-done:
		c.Fatalf("ShardCreate returned before the creation started: %v", err)
	case <-time.After(5 * time.Second):
		c.Fatal("ShardCreate did not start the creation")
	}

	// The second request must be rejected while the first one is in flight.
	ret, err := server.ShardCreate(context.Background(), newReq())
	c.Assert(ret, IsNil)
	c.Assert(grpcstatus.Code(err), Equals, grpccodes.AlreadyExists, Commentf("unexpected error %v", err))

	releaseCreate()
	select {
	case err := <-done:
		c.Assert(err, IsNil)
	case <-time.After(5 * time.Second):
		c.Fatal("ShardCreate did not return after release")
	}

	mu.Lock()
	c.Assert(calls, Equals, 1, Commentf("the creation ran %d times", calls))
	mu.Unlock()

	server.RLock()
	defer server.RUnlock()
	c.Assert(len(server.shardCreatingMap), Equals, 0, Commentf("the creating record was not removed"))
	shard := server.shardMap[GetShardName("volume", 0)]
	c.Assert(shard, NotNil)
	shard.RLock()
	defer shard.RUnlock()
	c.Assert(shard.State, Equals, types.InstanceState(types.InstanceStateRunning))
}
