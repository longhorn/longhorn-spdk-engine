package spdk

import (
	"context"
	"encoding/base64"
	"strings"

	"github.com/longhorn/backupstore"
	btypes "github.com/longhorn/backupstore/types"
	"github.com/longhorn/types/pkg/generated/spdkrpc"
	"github.com/sirupsen/logrus"

	safelog "github.com/longhorn/longhorn-spdk-engine/pkg/log"

	. "gopkg.in/check.v1"
)

func validBackupEncryptionCredential() map[string]string {
	return map[string]string{
		btypes.BackupEncryptionSecret: "backup-enc-secret",
		btypes.BackupEncryptionKey:    base64.StdEncoding.EncodeToString(make([]byte, 32)),
	}
}

func invalidBackupEncryptionCredential() map[string]string {
	return map[string]string{
		btypes.BackupEncryptionSecret: "backup-enc-secret",
	}
}

func (s *TestSuite) TestReplicaBackupRestoreRejectsInvalidEncryptionCredential(c *C) {
	r := &Replica{
		Name: "replica-enc",
		log:  safelog.NewSafeLogger(logrus.WithField("test", "enc")),
	}

	err := r.BackupRestore(nil, "vfs:///tmp/backups?backup=b1&volume=v1", "snap-1", invalidBackupEncryptionCredential(), 1)
	c.Assert(err, NotNil)
	c.Assert(strings.Contains(err.Error(), "encryption"), Equals, true)
}

func (s *TestSuite) TestReplicaBackupCreateRejectsInvalidEncryptionCredential(c *C) {
	server := &Server{}

	_, err := server.ReplicaBackupCreate(context.Background(), &spdkrpc.BackupCreateRequest{
		BackupName:   "b1",
		BackupTarget: "vfs:///tmp/backups",
		VolumeName:   "v1",
		Credential:   invalidBackupEncryptionCredential(),
	})
	c.Assert(err, NotNil)
	c.Assert(strings.Contains(err.Error(), "encryption"), Equals, true)
}

func captureRestoreConfigs() (got *[]*backupstore.DeltaRestoreConfig, restore func()) {
	configs := []*backupstore.DeltaRestoreConfig{}
	origFull := restoreDeltaBlockBackupFn
	origInc := restoreDeltaBlockBackupIncrementallyFn
	restoreDeltaBlockBackupFn = func(ctx context.Context, cfg *backupstore.DeltaRestoreConfig) error {
		configs = append(configs, cfg)
		return nil
	}
	restoreDeltaBlockBackupIncrementallyFn = func(ctx context.Context, cfg *backupstore.DeltaRestoreConfig) error {
		configs = append(configs, cfg)
		return nil
	}
	return &configs, func() {
		restoreDeltaBlockBackupFn = origFull
		restoreDeltaBlockBackupIncrementallyFn = origInc
	}
}

func (s *TestSuite) TestReplicaBackupRestoreHelpersPassEncryptionConfig(c *C) {
	enc, err := backupstore.NewEncryptionConfig(validBackupEncryptionCredential())
	c.Assert(err, IsNil)
	c.Assert(enc, NotNil)

	got, restore := captureRestoreConfigs()
	defer restore()

	r := &Replica{
		Name: "replica-enc",
		log:  safelog.NewSafeLogger(logrus.WithField("test", "enc")),
		restore: &Restore{
			State: btypes.ProgressStateInProgress,
		},
	}

	c.Assert(r.backupRestore("vfs:///tmp/enc?backup=b1&volume=v1", "lvol-1", 1, enc), IsNil)
	c.Assert(r.backupRestoreIncrementally("vfs:///tmp/enc?backup=b1&volume=v1", "prev", "lvol-1", 1, enc), IsNil)
	c.Assert(*got, HasLen, 2)
	c.Assert((*got)[0].Encryption, Equals, enc)
	c.Assert((*got)[1].Encryption, Equals, enc)
	c.Assert((*got)[1].LastBackupName, Equals, "prev")
}

func (s *TestSuite) TestEngineBackupRestoreHelpersPassEncryptionConfig(c *C) {
	enc, err := backupstore.NewEncryptionConfig(validBackupEncryptionCredential())
	c.Assert(err, IsNil)
	c.Assert(enc, NotNil)

	got, restore := captureRestoreConfigs()
	defer restore()

	e := NewEngine("engine-enc", "vol-enc", "spdk-tcp-blockdev", 4096, make(chan interface{}, 1), 250, nil)
	e.restore = &EngineRestore{
		State: btypes.ProgressStateInProgress,
	}

	c.Assert(e.backupRestore("vfs:///tmp/enc?backup=b1&volume=v1", 1, enc), IsNil)
	c.Assert(e.backupRestoreIncrementally("vfs:///tmp/enc?backup=b1&volume=v1", "prev", 1, enc), IsNil)
	c.Assert(*got, HasLen, 2)
	c.Assert((*got)[0].Encryption, Equals, enc)
	c.Assert((*got)[1].Encryption, Equals, enc)
	c.Assert((*got)[1].LastBackupName, Equals, "prev")
}
