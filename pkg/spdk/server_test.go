package spdk

import (
	"context"
	"os"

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
		updateChs: map[types.InstanceType]chan interface{}{
			types.InstanceTypeReplica: make(chan interface{}, 1),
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
