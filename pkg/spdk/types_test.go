package spdk

import "testing"

func TestIsReplicaLvol(t *testing.T) {
	const replicaName = "vol-r-11111111"

	for _, tt := range []struct {
		name     string
		lvolName string
		want     bool
	}{
		{name: "head", lvolName: replicaName, want: true},
		{name: "snapshot", lvolName: GetReplicaSnapshotLvolName(replicaName, "snap-1"), want: true},
		{name: "rebuilding", lvolName: GetReplicaRebuildingLvolName(replicaName), want: true},
		{name: "cloning", lvolName: GetReplicaCloningLvolName(replicaName), want: true},
		{name: "cloning temporary head", lvolName: GetTmpSnapNameForCloningLvol(replicaName), want: true},
		{name: "expired", lvolName: GenerateReplicaExpiredLvolName(replicaName), want: true},
		{name: "another replica with a prefixed name", lvolName: replicaName + "-copy-r-22222222", want: false},
		{name: "another replica snapshot", lvolName: GetReplicaSnapshotLvolName(replicaName+"-copy-r-22222222", "snap-1"), want: false},
		{name: "unrelated lvol", lvolName: "other-r-33333333", want: false},
	} {
		t.Run(tt.name, func(t *testing.T) {
			if got := IsReplicaLvol(replicaName, tt.lvolName); got != tt.want {
				t.Errorf("IsReplicaLvol(%q, %q) = %v, want %v", replicaName, tt.lvolName, got, tt.want)
			}
		})
	}
}
