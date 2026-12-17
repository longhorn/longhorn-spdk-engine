package spdk

import (
	"context"
	"errors"
	"strings"

	grpccodes "google.golang.org/grpc/codes"
	grpcstatus "google.golang.org/grpc/status"
	. "gopkg.in/check.v1"

	"github.com/longhorn/types/pkg/generated/spdkrpc"

	commonnet "github.com/longhorn/go-common-libs/net"
)

// TestReplicaBackupCreateUsesServerIPFamily makes sure that
// ReplicaBackupCreate gives the server family, and not the replica family,
// to the pod IP selection of the backup. The selector hook returns an error,
// so the request stops before SPDK work.
func (s *TestSuite) TestReplicaBackupCreateUsesServerIPFamily(c *C) {
	errStop := errors.New("stop before SPDK work")

	testCases := map[string]struct {
		serverFamily  commonnet.IPFamily
		replicaFamily commonnet.IPFamily
		wantFamily    commonnet.IPFamily
	}{
		"IPv4 server with an IPv6 replica": {
			serverFamily:  commonnet.IPFamilyIPv4,
			replicaFamily: commonnet.IPFamilyIPv6,
			wantFamily:    commonnet.IPFamilyIPv4,
		},
		"IPv6 server with an IPv4 replica": {
			serverFamily:  commonnet.IPFamilyIPv6,
			replicaFamily: commonnet.IPFamilyIPv4,
			wantFamily:    commonnet.IPFamilyIPv6,
		},
	}

	origBackupGetIPForPod := backupGetIPForPod
	defer func() { backupGetIPForPod = origBackupGetIPForPod }()

	for name, tc := range testCases {
		comment := Commentf("test case: %s", name)

		var gotFamilies []commonnet.IPFamily
		backupGetIPForPod = func(family commonnet.IPFamily) (string, error) {
			gotFamilies = append(gotFamilies, family)
			return "", errStop
		}

		replica := NewReplica(context.Background(), "replica-a", "disk-a", "uuid-a", 1<<20, true, tc.replicaFamily, make(chan any, 1), nil)
		srv := &Server{
			ipFamily:  tc.serverFamily,
			backupMap: map[string]*Backup{},
			replicaMap: map[string]*Replica{
				replica.Name: replica,
			},
		}

		_, err := srv.ReplicaBackupCreate(context.Background(), &spdkrpc.BackupCreateRequest{
			BackupName:   "backup-a",
			SnapshotName: "snap-a",
			VolumeName:   "vol-a",
			ReplicaName:  replica.Name,
			BackupTarget: "nfs://192.0.2.30:/backups",
		})
		c.Assert(grpcstatus.Code(err), Equals, grpccodes.Internal, comment)
		c.Assert(strings.Contains(err.Error(), errStop.Error()), Equals, true, Commentf("test case: %s: error %v", name, err))
		c.Assert(gotFamilies, DeepEquals, []commonnet.IPFamily{tc.wantFamily}, comment)
		c.Assert(srv.backupMap, HasLen, 0, comment)
	}
}
