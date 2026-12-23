package spdk

import (
	"context"
	"os"
	"strings"

	"github.com/sirupsen/logrus"

	. "gopkg.in/check.v1"

	"github.com/longhorn/types/pkg/generated/spdkrpc"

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
	lvsUUIDNameMap := map[string]string{lvsUUID: lvsName}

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

	server.addUncachedLvolObjects(state, bdevLvolMap, lvsUUIDNameMap)

	replica := state.replicaMap[replicaName]
	c.Assert(replica, NotNil, Commentf("replica %q was not created; replicaMap = %v", replicaName, state.replicaMap))
	c.Assert(replica.ipFamily, Equals, serverFamily, Commentf("unexpected rebuilt replica family"))
	c.Assert(state.replicaMapForSync[replicaName] == replica, Equals, true,
		Commentf("replica %q is not in replicaMapForSync", replicaName))

	shard := state.shardMap[shardName]
	c.Assert(shard, NotNil, Commentf("shard %q was not created; shardMap = %v", shardName, state.shardMap))
	c.Assert(shard.ipFamily, Equals, serverFamily, Commentf("unexpected rebuilt shard family"))
	c.Assert(state.shardMapForSync[shardName] == shard, Equals, true,
		Commentf("shard %q is not in shardMapForSync", shardName))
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
		record := NewEngineFrontend("ef-a", "engine-a", "vol-a", types.FrontendSPDKTCPNvmf, 1<<20, 0, 0, make(chan any, 1), nil, false)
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
