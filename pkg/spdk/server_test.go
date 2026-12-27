package spdk

import (
	"context"
	"errors"
	"sync"

	"google.golang.org/protobuf/types/known/emptypb"

	grpccodes "google.golang.org/grpc/codes"
	grpcstatus "google.golang.org/grpc/status"
	. "gopkg.in/check.v1"

	"github.com/longhorn/types/pkg/generated/spdkrpc"

	commonbitmap "github.com/longhorn/go-common-libs/bitmap"
	spdkclient "github.com/longhorn/go-spdk-helper/pkg/spdk/client"
	spdktypes "github.com/longhorn/go-spdk-helper/pkg/spdk/types"

	"github.com/longhorn/longhorn-spdk-engine/pkg/types"
)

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
	server.addUncachedLvolObjects(state, bdevLvolMap, map[string]string{createRaceLvsUUID: createRaceLvsName})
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
