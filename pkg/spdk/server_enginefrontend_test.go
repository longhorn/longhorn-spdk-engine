package spdk

import (
	"context"

	grpccodes "google.golang.org/grpc/codes"
	grpcstatus "google.golang.org/grpc/status"
	. "gopkg.in/check.v1"

	"github.com/longhorn/types/pkg/generated/spdkrpc"

	commonnet "github.com/longhorn/go-common-libs/net"

	lhtypes "github.com/longhorn/longhorn-spdk-engine/pkg/types"
)

// TestEngineFrontendCreateIPFamily checks which target addresses
// EngineFrontendCreate accepts for each server family. A family mismatch or a
// failed local IP lookup must not evict the pending recovery frontend.
func (s *TestSuite) TestEngineFrontendCreateIPFamily(c *C) {
	testCases := map[string]struct {
		serverFamily  commonnet.IPFamily
		targetAddress string
		wantCode      grpccodes.Code
		wantEngineIP  string
	}{
		"IPv4 server accepts an IPv4 target": {
			serverFamily:  commonnet.IPFamilyIPv4,
			targetAddress: "192.0.2.20:20001",
			wantCode:      grpccodes.OK,
			wantEngineIP:  "192.0.2.20",
		},
		"IPv6 server accepts an IPv6 target": {
			serverFamily:  commonnet.IPFamilyIPv6,
			targetAddress: "[2001:db8::20]:20001",
			wantCode:      grpccodes.OK,
			wantEngineIP:  "2001:db8::20",
		},
		"unspecified server accepts an IPv6 target": {
			serverFamily:  commonnet.IPFamilyUnspecified,
			targetAddress: "[2001:db8::20]:20001",
			wantCode:      grpccodes.OK,
			wantEngineIP:  "2001:db8::20",
		},
		"IPv4 server rejects an IPv6 target": {
			serverFamily:  commonnet.IPFamilyIPv4,
			targetAddress: "[2001:db8::20]:20001",
			wantCode:      grpccodes.InvalidArgument,
		},
		"IPv6 server rejects an IPv4 target": {
			serverFamily:  commonnet.IPFamilyIPv6,
			targetAddress: "192.0.2.20:20001",
			wantCode:      grpccodes.InvalidArgument,
		},
		// NewServer rejects an invalid family. Here it makes the pod IP
		// lookup fail on every host, also on a host with a storage network.
		"empty target with a failed pod IP lookup fails": {
			serverFamily:  commonnet.IPFamily("invalid"),
			targetAddress: "",
			wantCode:      grpccodes.Internal,
		},
	}

	for name, tc := range testCases {
		comment := Commentf("test case: %s", name)

		updateCh := make(chan any, 10)
		pending := NewEngineFrontend("ef-a", "engine-old", "vol-a", lhtypes.FrontendSPDKTCPNvmf, 1024, 0, 0, updateCh, nil, false)
		srv := &Server{
			ipFamily: tc.serverFamily,
			engineFrontendMap: map[string]*EngineFrontend{
				pending.Name: pending,
			},
			volumeHostLocks: map[string]*volumeHostLockEntry{},
			updateChs: map[lhtypes.InstanceType]chan any{
				lhtypes.InstanceTypeEngineFrontend: updateCh,
			},
		}

		_, err := srv.EngineFrontendCreate(context.Background(), &spdkrpc.EngineFrontendCreateRequest{
			Name:          "ef-a",
			EngineName:    "engine-new",
			VolumeName:    "vol-a",
			Frontend:      lhtypes.FrontendSPDKTCPNvmf,
			SpecSize:      2048,
			TargetAddress: tc.targetAddress,
		})
		c.Assert(grpcstatus.Code(err), Equals, tc.wantCode, Commentf("test case: %s: error %v", name, err))

		srv.RLock()
		current := srv.engineFrontendMap["ef-a"]
		srv.RUnlock()
		c.Assert(current, NotNil, comment)

		if tc.wantCode != grpccodes.OK {
			c.Assert(current, Equals, pending, comment)
			c.Assert(pending.State, Equals, lhtypes.InstanceState(lhtypes.InstanceStatePending), comment)
			continue
		}
		c.Assert(current, Not(Equals), pending, comment)
		c.Assert(current.State, Equals, lhtypes.InstanceState(lhtypes.InstanceStateRunning), comment)
		c.Assert(current.EngineIP, Equals, tc.wantEngineIP, comment)
		c.Assert(pending.State, Equals, lhtypes.InstanceState(lhtypes.InstanceStateTerminating), comment)
	}
}
