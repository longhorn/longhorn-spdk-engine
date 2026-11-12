package spdk

import (
	"errors"
	"fmt"
	"os"
	"strings"
	"time"

	. "gopkg.in/check.v1"

	"github.com/longhorn/backupstore"
	"github.com/longhorn/go-spdk-helper/pkg/initiator"
	"github.com/longhorn/types/pkg/generated/spdkrpc"

	btypes "github.com/longhorn/backupstore/types"
	commonnet "github.com/longhorn/go-common-libs/net"
	spdkclient "github.com/longhorn/go-spdk-helper/pkg/spdk/client"
	spdktypes "github.com/longhorn/go-spdk-helper/pkg/spdk/types"

	"github.com/longhorn/longhorn-spdk-engine/pkg/api"

	lhtypes "github.com/longhorn/longhorn-spdk-engine/pkg/types"
)

// newTestReplicaBackend is a test-only helper that builds a replicaBackend
// with explicit mode/address so the tests can exercise mode-state branches in
// engine helpers without going through connectNVMfBdev.
func newTestReplicaBackend(name, address string, mode lhtypes.Mode) *replicaBackend {
	u := newReplicaBackend(name, address, nil)
	u.SetMode(mode)
	return u
}

// Tests for ensureReplicaModeForInfoUpdate, which is called by
// checkAndUpdateInfoFromReplicasNoLock - a function now invoked at the end of
// BackupRestoreFinish to refresh engine state from replica info.
func (s *TestSuite) TestEnsureReplicaModeForInfoUpdate(c *C) {
	fmt.Println("Testing ensureReplicaModeForInfoUpdate with various replica modes")

	type testCase struct {
		mode         lhtypes.Mode
		expectedOK   bool
		expectedMode lhtypes.Mode
	}
	testCases := map[string]testCase{
		"RW qualifies": {
			mode:         lhtypes.ModeRW,
			expectedOK:   true,
			expectedMode: lhtypes.ModeRW,
		},
		"WO qualifies": {
			mode:         lhtypes.ModeWO,
			expectedOK:   true,
			expectedMode: lhtypes.ModeWO,
		},
		"ERR does not qualify": {
			mode:         lhtypes.ModeERR,
			expectedOK:   false,
			expectedMode: lhtypes.ModeERR,
		},
		"unexpected mode downgrades to ERR": {
			mode:         lhtypes.Mode("UNKNOWN"),
			expectedOK:   false,
			expectedMode: lhtypes.ModeERR,
		},
	}
	for testName, tc := range testCases {
		c.Logf("testing ensureReplicaModeForInfoUpdate.%v", testName)

		e := NewEngine("engine-a", "vol-a", lhtypes.FrontendSPDKTCPBlockdev, commonnet.IPFamilyUnspecified, 10, make(chan interface{}, 1), defaultTestSnapshotMaxCount, nil)
		rs := newTestReplicaBackend("replica-1", "10.0.0.1:1234", tc.mode)

		ok := e.ensureReplicaModeForInfoUpdate("replica-1", rs)

		c.Assert(ok, Equals, tc.expectedOK)
		c.Assert(rs.Mode(), Equals, tc.expectedMode)
	}
}

// Tests for checkAndUpdateInfoFromReplicasNoLock with edge-case replica maps.
// This function is now called by BackupRestoreFinish after setting replicas
// to ModeRW.
func (s *TestSuite) TestCheckAndUpdateInfoFromReplicasNoLockEmptyMap(c *C) {
	fmt.Println("Testing checkAndUpdateInfoFromReplicasNoLock: empty backends does not panic")

	e := NewEngine("engine-a", "vol-a", lhtypes.FrontendSPDKTCPBlockdev, commonnet.IPFamilyUnspecified, 10, make(chan interface{}, 1), defaultTestSnapshotMaxCount, nil)
	e.backends = map[string]Backend{}

	// Should not panic with empty map
	e.checkAndUpdateInfoFromReplicasNoLock()
}

func (s *TestSuite) TestCheckAndUpdateInfoFromReplicasNoLockAllERRSkipped(c *C) {
	fmt.Println("Testing checkAndUpdateInfoFromReplicasNoLock: all-ERR replicas are skipped without network calls")

	e := NewEngine("engine-a", "vol-a", lhtypes.FrontendSPDKTCPBlockdev, commonnet.IPFamilyUnspecified, 10, make(chan interface{}, 1), defaultTestSnapshotMaxCount, nil)
	e.backends = map[string]Backend{
		"replica-1": newTestReplicaBackend("replica-1", "10.0.0.1:1234", lhtypes.ModeERR),
		"replica-2": newTestReplicaBackend("replica-2", "10.0.0.2:1234", lhtypes.ModeERR),
	}

	// All replicas are ERR, so ensureReplicaModeForInfoUpdate returns false
	// for each one. No inspectReplicaForInfoUpdate or network calls occur.
	e.checkAndUpdateInfoFromReplicasNoLock()

	// Modes remain ERR (not downgraded further)
	c.Assert(e.backends["replica-1"].Mode(), Equals, lhtypes.Mode(lhtypes.ModeERR))
	c.Assert(e.backends["replica-2"].Mode(), Equals, lhtypes.Mode(lhtypes.ModeERR))
}

func (s *TestSuite) TestEngineFrontendTeardownRestoreInitiatorMarksStopped(c *C) {
	fmt.Println("Testing EngineFrontend.teardownRestoreInitiator marks the temporary restore frontend stopped")

	ef := NewEngineFrontend("ef-a", "engine-a", "vol-a", lhtypes.FrontendSPDKTCPBlockdev, 1024, 0, 0, make(chan interface{}, 1), nil)
	ef.State = lhtypes.InstanceStateRunning
	ef.IsRestoring = true
	ef.Endpoint = "/dev/longhorn/vol-a"
	ef.NvmeTcpFrontend.TargetIP = "10.0.0.1"
	ef.NvmeTcpFrontend.TargetPort = 2000
	ef.NvmeTcpFrontend.Nqn = getStableVolumeNQN("vol-a")
	ef.NvmeTcpFrontend.Nguid = getStableVolumeNGUID("vol-a")

	c.Assert(ef.teardownRestoreInitiator(), IsNil)

	c.Assert(string(ef.State), Equals, string(lhtypes.InstanceStateStopped))
	c.Assert(ef.Frontend, Equals, "")
	c.Assert(ef.Endpoint, Equals, "")
	c.Assert(ef.NvmeTcpFrontend.TargetIP, Equals, "")
	c.Assert(ef.NvmeTcpFrontend.TargetPort, Equals, int32(0))
	c.Assert(ef.NvmeTcpFrontend.Nqn, Equals, "")
	c.Assert(ef.NvmeTcpFrontend.Nguid, Equals, "")
}

func (s *TestSuite) TestEngineFrontendTeardownRestoreInitiatorKeepsTerminating(c *C) {
	fmt.Println("Testing EngineFrontend.teardownRestoreInitiator does not overwrite the terminating state")

	ef := NewEngineFrontend("ef-a", "engine-a", "vol-a", lhtypes.FrontendSPDKTCPBlockdev, 1024, 0, 0, make(chan interface{}, 1), nil)
	ef.State = lhtypes.InstanceStateTerminating
	ef.IsRestoring = true

	c.Assert(ef.teardownRestoreInitiator(), IsNil)

	// No current caller reaches teardownRestoreInitiator with a terminating
	// frontend. This checks the guard itself, not a real flow: a terminating
	// frontend is never marked stopped.
	c.Assert(string(ef.State), Equals, string(lhtypes.InstanceStateTerminating))
}

func (s *TestSuite) TestEngineFrontendTeardownRestoreInitiatorReleasesLockDuringDisconnect(c *C) {
	fmt.Println("Testing EngineFrontend.teardownRestoreInitiator does not hold the frontend lock while the disconnect is blocked")

	originalStop := stopRestoreInitiator
	defer func() { stopRestoreInitiator = originalStop }()

	disconnectEntered := make(chan struct{})
	releaseDisconnect := make(chan struct{})
	stopRestoreInitiator = func(*initiator.Initiator) error {
		close(disconnectEntered)
		<-releaseDisconnect
		return nil
	}

	ef := NewEngineFrontend("ef-a", "engine-a", "vol-a", lhtypes.FrontendSPDKTCPBlockdev, 1024, 0, 0, make(chan interface{}, 1), nil)
	ef.State = lhtypes.InstanceStateRunning
	ef.initiator = &initiator.Initiator{}

	done := make(chan error, 1)
	go func() { done <- ef.teardownRestoreInitiator() }()

	select {
	case <-disconnectEntered:
	case <-time.After(5 * time.Second):
		c.Fatal("the disconnect was never entered")
	}

	// The server reads the restore frontend under its own lock while
	// rejecting a create or a restore; that read must not wait for the
	// disconnect.
	c.Assert(ef.TryRLock(), Equals, true)
	ef.RUnlock()

	close(releaseDisconnect)
	select {
	case err := <-done:
		c.Assert(err, IsNil)
	case <-time.After(5 * time.Second):
		c.Fatal("teardownRestoreInitiator did not return after the disconnect was released")
	}
	c.Assert(ef.initiator, IsNil)
	c.Assert(string(ef.State), Equals, string(lhtypes.InstanceStateStopped))
}

func (s *TestSuite) TestTeardownRestoreFrontendSuccessStopsAndUnregisters(c *C) {
	fmt.Println("Testing EngineFrontend.teardownRestoreFrontend stops the frontend and unregisters it after a successful teardown")

	ef := NewEngineFrontend("ef-a", "engine-a", "vol-a", lhtypes.FrontendSPDKTCPBlockdev, 1024, 0, 0, make(chan interface{}, 1), nil)
	ef.State = lhtypes.InstanceStateRunning
	ef.IsRestoring = true
	unregistered := false
	ef.unregisterRestoreFrontendFn = func() { unregistered = true }

	ef.teardownRestoreFrontend()

	c.Assert(string(ef.State), Equals, string(lhtypes.InstanceStateStopped))
	c.Assert(ef.ErrorMsg, Equals, "")
	c.Assert(ef.IsRestoring, Equals, false)
	// The data path is gone, so the engine can accept a new restore.
	c.Assert(unregistered, Equals, true)
	c.Assert(isClosed(ef.restoreTeardownDone), Equals, true)
}

func (s *TestSuite) TestTeardownRestoreFrontendExhaustionMarksErrorAndStaysRegistered(c *C) {
	fmt.Println("Testing EngineFrontend.teardownRestoreFrontend marks the frontend error, keeps the initiator handle and stays registered when retries are exhausted")

	originalInterval := restoreInitiatorTeardownRetryInterval
	originalTimeout := restoreInitiatorTeardownTimeout
	defer func() {
		restoreInitiatorTeardownRetryInterval = originalInterval
		restoreInitiatorTeardownTimeout = originalTimeout
	}()
	restoreInitiatorTeardownRetryInterval = time.Millisecond
	restoreInitiatorTeardownTimeout = 5 * time.Millisecond

	ef := NewEngineFrontend("ef-a", "engine-a", "vol-a", lhtypes.FrontendSPDKTCPBlockdev, 1024, 0, 0, make(chan interface{}, 1), nil)
	ef.State = lhtypes.InstanceStateRunning
	ef.IsRestoring = true
	// An initiator without NVMe-TCP info makes StopDisconnectFirst fail
	// deterministically without touching the host.
	failingInitiator, err := initiator.NewInitiator("vol-a", "", nil, &initiator.UblkInfo{BdevName: "bdev-a"})
	c.Assert(err, IsNil)
	ef.initiator = failingInitiator
	unregistered := false
	ef.unregisterRestoreFrontendFn = func() { unregistered = true }

	ef.teardownRestoreFrontend()

	c.Assert(string(ef.State), Equals, string(lhtypes.InstanceStateError))
	c.Assert(strings.Contains(ef.ErrorMsg, "failed to tear down the restore initiator"), Equals, true)
	// The handle stays with the errored frontend; the error message is the
	// only record that the kernel controller may still be connected.
	c.Assert(ef.initiator, NotNil)
	c.Assert(ef.IsRestoring, Equals, false)
	// The data path is still up, so the engine must keep rejecting new
	// restores.
	c.Assert(unregistered, Equals, false)
	// The goroutine has exited, so an engine deletion has nothing to wait
	// for and drops the entry itself.
	c.Assert(isClosed(ef.restoreTeardownDone), Equals, true)
}

func (s *TestSuite) TestTeardownRestoreFrontendDeletionStopsRetriesAndUnregisters(c *C) {
	fmt.Println("Testing EngineFrontend.teardownRestoreFrontend stops retrying, leaves the state alone and unregisters the frontend when the engine is being deleted")

	originalInterval := restoreInitiatorTeardownRetryInterval
	originalTimeout := restoreInitiatorTeardownTimeout
	defer func() {
		restoreInitiatorTeardownRetryInterval = originalInterval
		restoreInitiatorTeardownTimeout = originalTimeout
	}()
	// A long timeout proves the early return comes from the closed stop
	// channel, not from retry exhaustion.
	restoreInitiatorTeardownRetryInterval = 10 * time.Second
	restoreInitiatorTeardownTimeout = time.Hour

	ef := NewEngineFrontend("ef-a", "engine-a", "vol-a", lhtypes.FrontendSPDKTCPBlockdev, 1024, 0, 0, make(chan interface{}, 1), nil)
	ef.State = lhtypes.InstanceStateRunning
	ef.IsRestoring = true
	// An initiator without NVMe-TCP info makes StopDisconnectFirst fail
	// deterministically without touching the host.
	failingInitiator, err := initiator.NewInitiator("vol-a", "", nil, &initiator.UblkInfo{BdevName: "bdev-a"})
	c.Assert(err, IsNil)
	ef.initiator = failingInitiator
	unregistered := false
	ef.unregisterRestoreFrontendFn = func() { unregistered = true }

	done := make(chan struct{})
	go func() {
		ef.teardownRestoreFrontend()
		close(done)
	}()
	// Signal the deletion after the first attempt has failed and the loop is
	// waiting for the next retry.
	time.Sleep(100 * time.Millisecond)
	ef.signalStop()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		c.Fatal("teardownRestoreFrontend did not return after the stop channel was closed")
	}

	// The frontend state is left as is: the last attempt just failed and
	// another one right away would only extend the delete.
	c.Assert(ef.initiator, NotNil)
	c.Assert(string(ef.State), Equals, string(lhtypes.InstanceStateRunning))
	c.Assert(ef.IsRestoring, Equals, true)
	// The deletion must not leave the engine rejecting new restores forever.
	c.Assert(unregistered, Equals, true)
}

func (s *TestSuite) TestTeardownRestoreFrontendDeletionBeforeFirstAttemptMakesFinalAttempt(c *C) {
	fmt.Println("Testing EngineFrontend.teardownRestoreFrontend makes one final teardown attempt and unregisters when the engine was deleted before the first attempt")

	originalStop := stopRestoreInitiator
	defer func() { stopRestoreInitiator = originalStop }()
	stopCalls := 0
	stopRestoreInitiator = func(*initiator.Initiator) error {
		stopCalls++
		return nil
	}

	updateCh := make(chan interface{}, 1)
	ef := NewEngineFrontend("ef-a", "engine-a", "vol-a", lhtypes.FrontendSPDKTCPBlockdev, 1024, 0, 0, updateCh, nil)
	ef.State = lhtypes.InstanceStateRunning
	ef.IsRestoring = true
	ef.Endpoint = "/dev/longhorn/vol-a"
	ef.initiator = &initiator.Initiator{}
	unregistered := false
	ef.unregisterRestoreFrontendFn = func() { unregistered = true }
	ef.signalStop()

	ef.teardownRestoreFrontend()

	// Exactly one attempt: the host-side data path is torn down, but the
	// loop does not retry for a deleted engine.
	c.Assert(stopCalls, Equals, 1)
	c.Assert(ef.initiator, IsNil)
	c.Assert(ef.Endpoint, Equals, "")
	c.Assert(string(ef.State), Equals, string(lhtypes.InstanceStateStopped))
	c.Assert(ef.IsRestoring, Equals, false)
	// The engine is gone; nothing consumes an update for its frontend.
	c.Assert(len(updateCh), Equals, 0)
	c.Assert(unregistered, Equals, true)
	c.Assert(isClosed(ef.restoreTeardownDone), Equals, true)
}

func (s *TestSuite) TestTeardownRestoreFrontendDeletionBeforeFirstAttemptFailedFinalAttemptUnregisters(c *C) {
	fmt.Println("Testing EngineFrontend.teardownRestoreFrontend unregisters without marking the frontend error when the final teardown attempt for a deleted engine fails")

	originalStop := stopRestoreInitiator
	defer func() { stopRestoreInitiator = originalStop }()
	stopCalls := 0
	stopRestoreInitiator = func(*initiator.Initiator) error {
		stopCalls++
		return fmt.Errorf("controller busy")
	}

	updateCh := make(chan interface{}, 1)
	ef := NewEngineFrontend("ef-a", "engine-a", "vol-a", lhtypes.FrontendSPDKTCPBlockdev, 1024, 0, 0, updateCh, nil)
	ef.State = lhtypes.InstanceStateRunning
	ef.IsRestoring = true
	ef.Endpoint = "/dev/longhorn/vol-a"
	ef.initiator = &initiator.Initiator{}
	unregistered := false
	ef.unregisterRestoreFrontendFn = func() { unregistered = true }
	ef.signalStop()

	ef.teardownRestoreFrontend()

	// One attempt and no retry. The failure is logged, not stored: the
	// frontend belongs to a deleted engine and nothing reads its state.
	c.Assert(stopCalls, Equals, 1)
	c.Assert(ef.initiator, NotNil)
	c.Assert(ef.Endpoint, Equals, "/dev/longhorn/vol-a")
	c.Assert(string(ef.State), Equals, string(lhtypes.InstanceStateRunning))
	c.Assert(ef.ErrorMsg, Equals, "")
	c.Assert(ef.IsRestoring, Equals, false)
	c.Assert(len(updateCh), Equals, 0)
	// The engine the entry protected is gone, so the entry is dropped even
	// though the attempt failed.
	c.Assert(unregistered, Equals, true)
	c.Assert(isClosed(ef.restoreTeardownDone), Equals, true)
}

func (s *TestSuite) TestTeardownRestoreFrontendDeletionDuringFailedAttemptUnregisters(c *C) {
	fmt.Println("Testing EngineFrontend.teardownRestoreFrontend unregisters the frontend without marking it error when the engine is deleted while an attempt is still running and that attempt fails")

	originalStop := stopRestoreInitiator
	originalInterval := restoreInitiatorTeardownRetryInterval
	originalTimeout := restoreInitiatorTeardownTimeout
	defer func() {
		stopRestoreInitiator = originalStop
		restoreInitiatorTeardownRetryInterval = originalInterval
		restoreInitiatorTeardownTimeout = originalTimeout
	}()
	// A deadline already in the past when the attempt returns: without the
	// stop check after the attempt, the loop would mark the frontend error.
	restoreInitiatorTeardownRetryInterval = time.Millisecond
	restoreInitiatorTeardownTimeout = 0

	disconnectEntered := make(chan struct{})
	releaseDisconnect := make(chan struct{})
	stopRestoreInitiator = func(*initiator.Initiator) error {
		close(disconnectEntered)
		<-releaseDisconnect
		return fmt.Errorf("controller busy")
	}

	ef := NewEngineFrontend("ef-a", "engine-a", "vol-a", lhtypes.FrontendSPDKTCPBlockdev, 1024, 0, 0, make(chan interface{}, 1), nil)
	ef.State = lhtypes.InstanceStateRunning
	ef.IsRestoring = true
	ef.initiator = &initiator.Initiator{}
	unregistered := false
	ef.unregisterRestoreFrontendFn = func() { unregistered = true }

	done := make(chan struct{})
	go func() {
		ef.teardownRestoreFrontend()
		close(done)
	}()
	select {
	case <-disconnectEntered:
	case <-time.After(5 * time.Second):
		c.Fatal("the disconnect was never entered")
	}

	// The engine is deleted while the disconnect is blocked. Nothing can
	// interrupt the attempt; the goroutine must still be running.
	ef.signalStop()
	c.Assert(isClosed(ef.restoreTeardownDone), Equals, false)

	close(releaseDisconnect)
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		c.Fatal("teardownRestoreFrontend did not return after the disconnect was released")
	}

	// The engine the entry protected is gone, so the entry is dropped even
	// though the attempt failed, and the frontend is not marked error.
	c.Assert(unregistered, Equals, true)
	c.Assert(string(ef.State), Equals, string(lhtypes.InstanceStateRunning))
	c.Assert(ef.ErrorMsg, Equals, "")
	c.Assert(ef.initiator, NotNil)
	c.Assert(isClosed(ef.restoreTeardownDone), Equals, true)
}

func (s *TestSuite) TestEngineFrontendBackupRestoreAbortsWhenEngineIsDeleted(c *C) {
	fmt.Println("Testing EngineFrontend.BackupRestore aborts the setup when the engine is being deleted")

	e := NewEngine("engine-a", "vol-a", lhtypes.FrontendEmpty, commonnet.IPFamilyUnspecified, 10, make(chan interface{}, 1), defaultTestSnapshotMaxCount, nil)
	ef := NewEngineFrontend("engine-a-restore", "engine-a", "vol-a", lhtypes.FrontendSPDKTCPBlockdev, 1024, 0, 0, make(chan interface{}, 2), nil)
	unregistered := false
	ef.unregisterRestoreFrontendFn = func() { unregistered = true }

	// The engine was deleted right after the restore frontend was registered.
	ef.signalStop()

	// The nil SPDK client proves no setup stage ran: creating the target or
	// the initiator with it would panic.
	_, err := ef.BackupRestore(e, nil, "backup://target?backup=backup-1&volume=vol-a", nil, 0, nil)

	c.Assert(err, NotNil)
	c.Assert(strings.Contains(err.Error(), "is being deleted"), Equals, true)
	c.Assert(ef.IsRestoring, Equals, false)
	// Nothing was created, so the engine can accept a new restore and an
	// engine deletion has nothing to wait for.
	c.Assert(unregistered, Equals, true)
	c.Assert(isClosed(ef.restoreTeardownDone), Equals, true)
}

func (s *TestSuite) TestEngineFrontendBackupRestoreFailureBeforeInitiatorMarksTeardownDone(c *C) {
	fmt.Println("Testing EngineFrontend.BackupRestore unregisters the frontend and marks the teardown done when it fails before an initiator is attached")

	ef := NewEngineFrontend("ef-a", "engine-a", "vol-a", lhtypes.FrontendSPDKTCPBlockdev, 1024, 0, 0, make(chan interface{}, 1), nil)
	// An existing endpoint makes BackupRestore fail before any host state is
	// touched, so no teardown goroutine is ever started.
	ef.Endpoint = "/dev/longhorn/vol-a"
	unregistered := false
	ef.unregisterRestoreFrontendFn = func() { unregistered = true }

	_, err := ef.BackupRestore(nil, nil, "backup://target?backup=backup-1&volume=vol-a", nil, 0, nil)
	c.Assert(err, NotNil)

	// There is nothing to tear down, so an engine deletion must not wait.
	c.Assert(unregistered, Equals, true)
	c.Assert(isClosed(ef.restoreTeardownDone), Equals, true)
}

// isClosed reports whether ch is closed without blocking.
func isClosed(ch <-chan struct{}) bool {
	select {
	case <-ch:
		return true
	default:
		return false
	}
}

func (s *TestSuite) TestEngineReplicaAddRejectedDuringRestore(c *C) {
	fmt.Println("Testing Engine.ReplicaAdd is rejected while restore is in progress")

	e := NewEngine("engine-a", "vol-a", lhtypes.FrontendEmpty, commonnet.IPFamilyUnspecified, 10, make(chan interface{}, 1), defaultTestSnapshotMaxCount, nil)
	e.State = lhtypes.InstanceStateRunning
	e.IsRestoring = true

	err := e.ReplicaAdd(nil, "replica-new", "10.0.0.2:20000", false, "", "", "", nil)

	c.Assert(err, NotNil)
	c.Assert(strings.Contains(err.Error(), "restore is in progress"), Equals, true)
}

func (s *TestSuite) TestRecordBackupRestoreStartErrorExposedInRestoreStatus(c *C) {
	fmt.Println("Testing restore start errors are exposed through Engine.RestoreStatus")

	e := NewEngine("engine-a", "vol-a", lhtypes.FrontendEmpty, commonnet.IPFamilyUnspecified, 10, make(chan interface{}, 1), defaultTestSnapshotMaxCount, nil)
	e.backends = map[string]Backend{
		"replica-1": newTestReplicaBackend("replica-1", "10.0.0.1:1234", lhtypes.ModeRW),
		"replica-2": newTestReplicaBackend("replica-2", "10.0.0.2:1234", lhtypes.ModeRW),
	}
	backupURL := "s3://backupbucket@us-east-1/backupstore?backup=backup-a&volume=vol-a"
	restoreErr := fmt.Errorf("backup was deleted")

	e.Lock()
	e.recordBackupRestoreStartErrorLocked(nil, backupURL, "", nil, restoreErr)
	e.Unlock()

	status, err := e.RestoreStatus()
	c.Assert(err, IsNil)
	c.Assert(status.Status, HasLen, 2)

	// The start error is not attributed to any replica, so it must surface as
	// an engine-level error and must not be fanned out to replica entries.
	c.Assert(status.EngineError, Equals, restoreErr.Error())
	for _, replicaStatus := range status.Status {
		c.Assert(replicaStatus.IsRestoring, Equals, false)
		c.Assert(replicaStatus.LastRestored, Equals, "")
		c.Assert(replicaStatus.CurrentRestoringBackup, Equals, "backup-a")
		c.Assert(replicaStatus.BackupUrl, Equals, backupURL)
		c.Assert(replicaStatus.State, Equals, "error")
		c.Assert(replicaStatus.Error, Equals, "")
	}
}

func (s *TestSuite) TestRestoreStatusReportsErrorOnlyOnErrorSourceReplica(c *C) {
	fmt.Println("Testing RestoreStatus reports the restore error only on the error source replica")

	e := NewEngine("engine-a", "vol-a", lhtypes.FrontendEmpty, commonnet.IPFamilyUnspecified, 10, make(chan interface{}, 1), defaultTestSnapshotMaxCount, nil)
	e.backends = map[string]Backend{
		"replica-1": newTestReplicaBackend("replica-1", "10.0.0.1:1234", lhtypes.ModeRW),
		"replica-2": newTestReplicaBackend("replica-2", "10.0.0.2:1234", lhtypes.ModeRW),
	}
	e.restore = NewEngineRestore(nil, "s3://backupbucket@us-east-1/backupstore?backup=backup-a&volume=vol-a", "backup-a", e, nil)
	// An attributed error is reported right away, even while the restore is
	// still running.
	e.IsRestoring = true
	e.restore.UpdateRestoreStatus("", 40, fmt.Errorf("qpair wedged"))
	e.restore.RecordErrorSource("replica-1")

	status, err := e.RestoreStatus()
	c.Assert(err, IsNil)
	c.Assert(status.EngineError, Equals, "")
	c.Assert(status.Status["10.0.0.1:1234"].Error, Equals, "qpair wedged")
	c.Assert(status.Status["10.0.0.2:1234"].Error, Equals, "")
}

func (s *TestSuite) TestRestoreStatusHoldsBackUnattributedErrorWhileRestoring(c *C) {
	fmt.Println("Testing RestoreStatus holds back an error without a source replica until the restore has ended")

	e := NewEngine("engine-a", "vol-a", lhtypes.FrontendEmpty, commonnet.IPFamilyUnspecified, 10, make(chan interface{}, 1), defaultTestSnapshotMaxCount, nil)
	e.backends = map[string]Backend{
		"replica-1": newTestReplicaBackend("replica-1", "10.0.0.1:1234", lhtypes.ModeRW),
	}
	e.restore = NewEngineRestore(nil, "s3://backupbucket@us-east-1/backupstore?backup=backup-a&volume=vol-a", "backup-a", e, nil)
	e.IsRestoring = true

	// A backupstore worker publishes its error before the restore watcher
	// has recorded which replica caused it.
	e.restore.UpdateRestoreStatus("", 40, fmt.Errorf("write failed"))

	status, err := e.RestoreStatus()
	c.Assert(err, IsNil)
	c.Assert(status.EngineError, Equals, "")
	c.Assert(status.Status["10.0.0.1:1234"].Error, Equals, "")

	// The restore has ended without a source replica; the error is final and
	// is reported at the engine level.
	e.IsRestoring = false

	status, err = e.RestoreStatus()
	c.Assert(err, IsNil)
	c.Assert(status.EngineError, Equals, "write failed")
	c.Assert(status.Status["10.0.0.1:1234"].Error, Equals, "")
}

func (s *TestSuite) TestRecordErrorSourceKeepsFirstRecordedName(c *C) {
	fmt.Println("Testing EngineRestore.RecordErrorSource keeps the first recorded error source")

	e := NewEngine("engine-a", "vol-a", lhtypes.FrontendEmpty, commonnet.IPFamilyUnspecified, 10, make(chan interface{}, 1), defaultTestSnapshotMaxCount, nil)
	e.restore = NewEngineRestore(nil, "s3://backupbucket@us-east-1/backupstore?backup=backup-a&volume=vol-a", "backup-a", e, nil)

	e.restore.RecordErrorSource("replica-1")
	e.restore.RecordErrorSource("replica-2")
	c.Assert(e.restore.ErrorSourceReplicaName, Equals, "replica-1")

	// A new restore cycle clears the attribution.
	e.restore.StartNewRestore("s3://backupbucket@us-east-1/backupstore?backup=backup-b&volume=vol-a", "backup-b", true)
	c.Assert(e.restore.ErrorSourceReplicaName, Equals, "")
}

func (s *TestSuite) TestRestoreStatusErrorSourceLeftMembershipFallsBackToEngineError(c *C) {
	fmt.Println("Testing RestoreStatus reports engine-level error when the error source is no longer a member")

	e := NewEngine("engine-a", "vol-a", lhtypes.FrontendEmpty, commonnet.IPFamilyUnspecified, 10, make(chan interface{}, 1), defaultTestSnapshotMaxCount, nil)
	e.backends = map[string]Backend{
		"replica-2": newTestReplicaBackend("replica-2", "10.0.0.2:1234", lhtypes.ModeRW),
	}
	e.restore = NewEngineRestore(nil, "s3://backupbucket@us-east-1/backupstore?backup=backup-a&volume=vol-a", "backup-a", e, nil)
	e.restore.UpdateRestoreStatus("", 40, fmt.Errorf("qpair wedged"))
	e.restore.RecordErrorSource("replica-1") // not in e.backends anymore

	status, err := e.RestoreStatus()
	c.Assert(err, IsNil)
	c.Assert(status.EngineError, Equals, "qpair wedged")
	c.Assert(status.Status["10.0.0.2:1234"].Error, Equals, "")
}

func (s *TestSuite) TestRestoreCycleContextEndsWithTheCycle(c *C) {
	fmt.Println("Testing the restore cycle context is canceled when the cycle ends and replaced for the next cycle")

	e := NewEngine("engine-a", "vol-a", lhtypes.FrontendEmpty, commonnet.IPFamilyUnspecified, 10, make(chan interface{}, 1), defaultTestSnapshotMaxCount, nil)
	e.restore = NewEngineRestore(nil, "s3://backupbucket@us-east-1/backupstore?backup=backup-a&volume=vol-a", "backup-a", e, nil)
	c.Assert(e.restore.Context().Err(), IsNil)

	// Recording the outcome ends the cycle: a block producer still blocked
	// on the bounded channel must exit with the workers.
	e.restore.FinalizeRestore(fmt.Errorf("restore idle"))
	c.Assert(e.restore.Context().Err(), NotNil)

	// The next cycle gets its own context.
	e.restore.StartNewRestore("s3://backupbucket@us-east-1/backupstore?backup=backup-b&volume=vol-a", "backup-b", false)
	c.Assert(e.restore.Context().Err(), IsNil)

	// The stop signal (idle abort, engine deletion) cancels it as well.
	e.restore.signalStop()
	c.Assert(e.restore.Context().Err(), NotNil)
}

func (s *TestSuite) TestRecordBackupRestoreStartErrorPreservesLastRestored(c *C) {
	fmt.Println("Testing restore start errors preserve last restored backup")

	e := NewEngine("engine-a", "vol-a", lhtypes.FrontendEmpty, commonnet.IPFamilyUnspecified, 10, make(chan interface{}, 1), defaultTestSnapshotMaxCount, nil)
	e.restore = NewEngineRestore(nil, "s3://backupbucket@us-east-1/backupstore?backup=backup-old&volume=vol-a", "backup-old", e, nil)
	e.restore.FinalizeRestore(nil)

	e.Lock()
	e.recordBackupRestoreStartErrorLocked(nil, "s3://backupbucket@us-east-1/backupstore?backup=backup-new&volume=vol-a", "", nil, fmt.Errorf("backup was deleted"))
	e.Unlock()

	c.Assert(e.restore.LastRestored, Equals, "backup-old")
	c.Assert(e.restore.CurrentRestoringBackup, Equals, "backup-new")
	c.Assert(string(e.restore.State), Equals, "error")
}

func newTestRestoreLockConflictError() error {
	return fmt.Errorf("failed to start full backup restore: %s backupstore/volumes/vol-a/locks/lock-a.lck when performing backup create/restore, %s",
		backupstore.ErrorMessageFailedToAcquireLock, backupstore.ErrorMessagePleaseTryAgainLater)
}

func (s *TestSuite) TestHandleBackupRestoreStartLockConflictOnFirstRestore(c *C) {
	fmt.Println("Testing a lock conflict on the first restore leaves no restore error behind")

	e := NewEngine("engine-a", "vol-a", lhtypes.FrontendEmpty, commonnet.IPFamilyUnspecified, 10, make(chan interface{}, 1), defaultTestSnapshotMaxCount, nil)
	e.backends = map[string]Backend{
		"replica-1": newTestReplicaBackend("replica-1", "10.0.0.1:1234", lhtypes.ModeRW),
		"replica-2": newTestReplicaBackend("replica-2", "10.0.0.2:1234", lhtypes.ModeRW),
	}
	backupURL := "s3://backupbucket@us-east-1/backupstore?backup=backup-a&volume=vol-a"
	e.restore = NewEngineRestore(nil, backupURL, "backup-a", e, nil)
	e.IsRestoring = true
	lockErr := newTestRestoreLockConflictError()
	resp := &spdkrpc.EngineBackupRestoreResponse{Errors: map[string]string{}}

	e.Lock()
	e.handleBackupRestoreStartErrorLocked(resp, nil, nil, lockErr)
	e.Unlock()
	e.IsRestoring = false

	c.Assert(e.restore, IsNil)
	c.Assert(resp.Errors, DeepEquals, map[string]string{
		"10.0.0.1:1234": lockErr.Error(),
		"10.0.0.2:1234": lockErr.Error(),
	})

	status, err := e.RestoreStatus()
	c.Assert(err, IsNil)
	c.Assert(status.Status, HasLen, 2)
	for _, replicaStatus := range status.Status {
		c.Assert(replicaStatus.IsRestoring, Equals, false)
		c.Assert(replicaStatus.Error, Equals, "")
	}
}

func (s *TestSuite) TestHandleBackupRestoreStartLockConflictRevertsIncrementalRestore(c *C) {
	fmt.Println("Testing a lock conflict on an incremental restore keeps the last restored backup")

	e := NewEngine("engine-a", "vol-a", lhtypes.FrontendEmpty, commonnet.IPFamilyUnspecified, 10, make(chan interface{}, 1), defaultTestSnapshotMaxCount, nil)
	e.backends = map[string]Backend{
		"replica-1": newTestReplicaBackend("replica-1", "10.0.0.1:1234", lhtypes.ModeRW),
	}
	oldURL := "s3://backupbucket@us-east-1/backupstore?backup=backup-old&volume=vol-a"
	e.restore = NewEngineRestore(nil, oldURL, "backup-old", e, nil)
	e.restore.FinalizeRestore(nil)

	prevRestore := e.restore
	prevRestoreStatus := prevRestore.DeepCopy()
	e.restore.StartNewRestore("s3://backupbucket@us-east-1/backupstore?backup=backup-new&volume=vol-a", "backup-new", true)
	resp := &spdkrpc.EngineBackupRestoreResponse{Errors: map[string]string{}}

	e.Lock()
	e.handleBackupRestoreStartErrorLocked(resp, prevRestore, prevRestoreStatus, newTestRestoreLockConflictError())
	e.Unlock()

	c.Assert(e.restore, Equals, prevRestore)
	c.Assert(e.restore.LastRestored, Equals, "backup-old")
	c.Assert(e.restore.CurrentRestoringBackup, Equals, "")
	c.Assert(e.restore.BackupURL, Equals, oldURL)
	c.Assert(e.restore.Error, Equals, "")
	c.Assert(string(e.restore.State), Equals, "complete")
	c.Assert(resp.Errors, HasLen, 1)
}

func (s *TestSuite) TestHandleBackupRestoreStartErrorRecordsNonLockError(c *C) {
	fmt.Println("Testing a non-lock restore start error is recorded and reported per replica")

	e := NewEngine("engine-a", "vol-a", lhtypes.FrontendEmpty, commonnet.IPFamilyUnspecified, 10, make(chan interface{}, 1), defaultTestSnapshotMaxCount, nil)
	e.backends = map[string]Backend{
		"replica-1": newTestReplicaBackend("replica-1", "10.0.0.1:1234", lhtypes.ModeRW),
	}
	e.restore = NewEngineRestore(nil, "s3://backupbucket@us-east-1/backupstore?backup=backup-a&volume=vol-a", "backup-a", e, nil)
	startErr := fmt.Errorf("failed to start full backup restore: source volume doesn't exist in backupstore")
	resp := &spdkrpc.EngineBackupRestoreResponse{Errors: map[string]string{}}

	e.Lock()
	e.handleBackupRestoreStartErrorLocked(resp, nil, nil, startErr)
	e.Unlock()

	c.Assert(e.restore, NotNil)
	c.Assert(e.restore.Error, Equals, startErr.Error())
	c.Assert(string(e.restore.State), Equals, "error")
	c.Assert(resp.Errors, DeepEquals, map[string]string{"10.0.0.1:1234": startErr.Error()})
}

func (s *TestSuite) TestRevertRestoresFinalizedGuardAndErrorSource(c *C) {
	fmt.Println("Testing EngineRestore.Revert restores the finalized guard and the error source that StartNewRestore reset")

	e := NewEngine("engine-a", "vol-a", lhtypes.FrontendEmpty, commonnet.IPFamilyUnspecified, 10, make(chan interface{}, 1), defaultTestSnapshotMaxCount, nil)
	e.restore = NewEngineRestore(nil, "s3://backupbucket@us-east-1/backupstore?backup=backup-old&volume=vol-a", "backup-old", e, nil)
	e.restore.FinalizeRestore(nil)
	c.Assert(e.restore.State, Equals, btypes.ProgressStateComplete)

	prevRestoreStatus := e.restore.DeepCopy()
	e.restore.StartNewRestore("s3://backupbucket@us-east-1/backupstore?backup=backup-new&volume=vol-a", "backup-new", true)
	e.restore.RecordErrorSource("replica-1")
	newCycleCtx := e.restore.Context()

	e.restore.Revert(prevRestoreStatus)

	c.Assert(e.restore.State, Equals, btypes.ProgressStateComplete)
	c.Assert(e.restore.LastRestored, Equals, "backup-old")
	c.Assert(e.restore.ErrorSourceReplicaName, Equals, "")
	c.Assert(newCycleCtx.Err(), NotNil)

	// The reverted restore is finished; a late status report must not touch it.
	e.restore.UpdateRestoreStatus("", 0, fmt.Errorf("late report"))
	c.Assert(e.restore.State, Equals, btypes.ProgressStateComplete)
	c.Assert(e.restore.Error, Equals, "")

	// The next restore still gets a fresh cycle.
	e.restore.StartNewRestore("s3://backupbucket@us-east-1/backupstore?backup=backup-new&volume=vol-a", "backup-new", true)
	c.Assert(e.restore.Context().Err(), IsNil)
	e.restore.UpdateRestoreStatus("", 10, nil)
	c.Assert(e.restore.Progress, Equals, 10)
}

func (s *TestSuite) TestHandleBackupRestoreStartLockConflictReleasesDroppedRestoreCycle(c *C) {
	fmt.Println("Testing a lock conflict that drops the new restore object releases its cycle context")

	e := NewEngine("engine-a", "vol-a", lhtypes.FrontendEmpty, commonnet.IPFamilyUnspecified, 10, make(chan interface{}, 1), defaultTestSnapshotMaxCount, nil)
	e.backends = map[string]Backend{
		"replica-1": newTestReplicaBackend("replica-1", "10.0.0.1:1234", lhtypes.ModeRW),
	}
	dropped := NewEngineRestore(nil, "s3://backupbucket@us-east-1/backupstore?backup=backup-a&volume=vol-a", "backup-a", e, nil)
	e.restore = dropped
	droppedCtx := dropped.Context()
	resp := &spdkrpc.EngineBackupRestoreResponse{Errors: map[string]string{}}

	e.Lock()
	e.handleBackupRestoreStartErrorLocked(resp, nil, nil, newTestRestoreLockConflictError())
	e.Unlock()

	c.Assert(e.restore, IsNil)
	c.Assert(droppedCtx.Err(), NotNil)
	// The engine context is not affected.
	c.Assert(e.ctx.Err(), IsNil)
}

func (s *TestSuite) TestBackupRestorePrepareReleasesReplacedErroredCycle(c *C) {
	fmt.Println("Testing the next restore releases the cycle context of the errored restore it replaces")

	e := NewEngine("engine-a", "vol-a", lhtypes.FrontendEmpty, commonnet.IPFamilyUnspecified, 10, make(chan interface{}, 1), defaultTestSnapshotMaxCount, nil)
	e.backends = map[string]Backend{
		"replica-1": newTestReplicaBackend("replica-1", "10.0.0.1:1234", lhtypes.ModeRW),
	}

	e.Lock()
	e.recordBackupRestoreStartErrorLocked(nil, "s3://backupbucket@us-east-1/backupstore?backup=backup-a&volume=vol-a", "backup-a", nil, fmt.Errorf("start failed"))
	errored := e.restore
	erroredCtx := errored.Context()
	c.Assert(erroredCtx.Err(), IsNil)

	_, err := e.backupRestorePrepare(nil, "s3://backupbucket@us-east-1/backupstore?backup=backup-b&volume=vol-a", nil, nil)
	e.Unlock()
	c.Assert(err, IsNil)

	c.Assert(e.restore, Not(Equals), errored)
	c.Assert(erroredCtx.Err(), NotNil)
	c.Assert(e.restore.Context().Err(), IsNil)
	c.Assert(e.ctx.Err(), IsNil)
}

func (s *TestSuite) TestBackupRestorePrepareKeepsSnapshotNameAcrossReplacedErroredCycle(c *C) {
	fmt.Println("Testing the next restore keeps the restore snapshot name of the errored cycle it replaces")

	e := NewEngine("engine-a", "vol-a", lhtypes.FrontendEmpty, commonnet.IPFamilyUnspecified, 10, make(chan interface{}, 1), defaultTestSnapshotMaxCount, nil)
	e.backends = map[string]Backend{
		"replica-1": newTestReplicaBackend("replica-1", "10.0.0.1:1234", lhtypes.ModeRW),
	}
	e.restore = NewEngineRestore(nil, "s3://backupbucket@us-east-1/backupstore?backup=backup-b&volume=vol-a", "backup-b", e, nil)
	e.restore.State = btypes.ProgressStateError
	e.restore.LastRestored = "backup-a"
	e.restore.SnapshotName = "restore-snap-a"

	e.Lock()
	_, err := e.backupRestorePrepare(nil, "s3://backupbucket@us-east-1/backupstore?backup=backup-c&volume=vol-a", nil, nil)
	e.Unlock()
	c.Assert(err, IsNil)

	// The backup store is unreachable here, so the incremental check fails
	// and LastRestored is cleared. The snapshot still exists on the replicas
	// and must still be deleted by the next completed restore.
	c.Assert(e.restore.LastRestored, Equals, "")
	c.Assert(e.restore.SnapshotName, Equals, "restore-snap-a")
}

func (s *TestSuite) TestFinalizeRestoreIgnoresLateWorkerReports(c *C) {
	fmt.Println("Testing EngineRestore ignores worker status reports after the outcome is recorded")

	e := NewEngine("engine-a", "vol-a", lhtypes.FrontendEmpty, commonnet.IPFamilyUnspecified, 10, make(chan interface{}, 1), defaultTestSnapshotMaxCount, nil)
	e.restore = NewEngineRestore(nil, "s3://backupbucket@us-east-1/backupstore?backup=backup-a&volume=vol-a", "backup-a", e, nil)
	e.restore.UpdateRestoreStatus("", 40, nil)

	idleErr := fmt.Errorf("restore idle: no block completed for 5m0s at 40%%, timeout 5m0s")
	e.restore.FinalizeRestore(idleErr)
	c.Assert(e.restore.State, Equals, btypes.ProgressStateError)
	c.Assert(e.restore.Error, Equals, idleErr.Error())
	reportsAtFinalize := e.restore.statusReports

	// A worker that was blocked in a write reports after the initiator is
	// torn down. Its cancelled error and progress must not change the
	// recorded outcome, nor count as a block completion.
	e.restore.UpdateRestoreStatus("", 40, fmt.Errorf("write failed: %v", btypes.ErrorMsgRestoreCancelled))
	e.restore.UpdateRestoreStatus("", 100, nil)
	c.Assert(e.restore.State, Equals, btypes.ProgressStateError)
	c.Assert(e.restore.Error, Equals, idleErr.Error())
	c.Assert(e.restore.Progress, Equals, 0)
	c.Assert(e.restore.statusReports, Equals, reportsAtFinalize)

	// Engine deletion after the outcome is recorded does not rewrite it either.
	e.restore.Stop()
	c.Assert(e.restore.State, Equals, btypes.ProgressStateError)
	c.Assert(e.restore.Error, Equals, idleErr.Error())

	// A new cycle accepts reports again.
	e.restore.StartNewRestore("s3://backupbucket@us-east-1/backupstore?backup=backup-b&volume=vol-a", "backup-b", false)
	c.Assert(e.restore.statusReports, Equals, uint64(0))
	e.restore.UpdateRestoreStatus("", 10, nil)
	c.Assert(e.restore.Progress, Equals, 10)
	c.Assert(e.restore.statusReports, Equals, uint64(1))
	c.Assert(e.restore.State, Equals, btypes.ProgressStateInProgress)

	// The watcher finalizes with the error a worker already reported; the
	// error must not be recorded twice.
	e.restore.UpdateRestoreStatus("", 10, fmt.Errorf("write failed: qpair wedged"))
	e.restore.FinalizeRestore(fmt.Errorf("%v", e.restore.Error))
	c.Assert(e.restore.State, Equals, btypes.ProgressStateError)
	c.Assert(e.restore.Error, Equals, "write failed: qpair wedged")
	c.Assert(e.restore.Progress, Equals, 0)
}

func (s *TestSuite) TestCheckAndUpdateInfoFromReplicasNoLockAppliesBackendView(c *C) {
	fmt.Println("Testing checkAndUpdateInfoFromReplicasNoLock applies SnapshotMap/Head/ActualSize from Backend.Get()")

	e := NewEngine("engine-a", "vol-a", lhtypes.FrontendSPDKTCPBlockdev, commonnet.IPFamilyUnspecified, 10, make(chan interface{}, 1), defaultTestSnapshotMaxCount, nil)
	u := newFakeBackend("r1", "10.0.0.1:1234")
	u.SetMode(lhtypes.ModeRW)
	headLvol := &api.Lvol{Name: "vol-head", Parent: "snap-1"}
	snap := &api.Lvol{Name: "snap-1", CreationTime: time.Now().Add(-1 * time.Hour).UTC().Format(time.RFC3339)}
	u.View = &BackendView{
		SpecSize:   100,
		ActualSize: 50,
		Head:       headLvol,
		Snapshots:  map[string]*api.Lvol{"snap-1": snap},
	}
	e.backends = map[string]Backend{"r1": u}

	e.checkAndUpdateInfoFromReplicasNoLock()

	c.Assert(e.SnapshotMap, NotNil)
	c.Assert(e.SnapshotMap["snap-1"], Not(IsNil))
	c.Assert(e.Head, Not(IsNil))
	c.Assert(e.Head.Name, Equals, "vol-head")
	c.Assert(e.ActualSize, Equals, uint64(50))
}

func (s *TestSuite) TestCheckAndUpdateInfoFromReplicasNoLockMarksERROnGetError(c *C) {
	fmt.Println("Testing checkAndUpdateInfoFromReplicasNoLock marks backend ERR when Backend.Get() returns an error")

	e := NewEngine("engine-a", "vol-a", lhtypes.FrontendSPDKTCPBlockdev, commonnet.IPFamilyUnspecified, 10, make(chan interface{}, 1), defaultTestSnapshotMaxCount, nil)
	u := newFakeBackend("r1", "10.0.0.1:1234")
	u.SetMode(lhtypes.ModeRW)
	u.ViewErr = errors.New("backend unavailable")
	e.backends = map[string]Backend{"r1": u}

	e.checkAndUpdateInfoFromReplicasNoLock()

	c.Assert(e.backends["r1"].Mode(), Equals, lhtypes.Mode(lhtypes.ModeERR))
}

func (s *TestSuite) TestResolveReplicaAncestorRoutesBackingImageThroughBackend(c *C) {
	fmt.Println("Testing resolveReplicaAncestor calls BackingImageGet via the Backend interface")

	e := NewEngine("engine-a", "vol-a", lhtypes.FrontendSPDKTCPBlockdev, commonnet.IPFamilyUnspecified, 10, make(chan interface{}, 1), defaultTestSnapshotMaxCount, nil)
	u := newFakeBackend("r1", "10.0.0.1:1234")
	u.SetMode(lhtypes.ModeRW)
	biSnap := &api.Lvol{Name: "bi-snap"}
	u.BackingImageView = &api.BackingImage{Snapshot: biSnap}
	view := &BackendView{
		BackingImageName: "ubuntu-22.04",
		LvsUUID:          "lvs-uuid-1",
		Head:             &api.Lvol{Name: "vol-head", Parent: "bi-snap"},
		Snapshots:        map[string]*api.Lvol{},
	}

	ancestor, foundBI, foundSnap, ok := e.resolveReplicaAncestor("r1", view, u, false, false)
	c.Assert(ok, Equals, true)
	c.Assert(foundBI, Equals, true)
	c.Assert(foundSnap, Equals, false) // no snapshots on this backend
	c.Assert(ancestor, Equals, biSnap)
	// BackingImageGet was forwarded via the Backend interface, not directly to a replica client.
	c.Assert(len(u.BackingImageCalls), Equals, 1)
	c.Assert(u.BackingImageCalls[0].Name, Equals, "ubuntu-22.04")
	c.Assert(u.BackingImageCalls[0].LvsUUID, Equals, "lvs-uuid-1")
}

func (s *TestSuite) TestResolveReplicaAncestorMarksERROnBackingImageError(c *C) {
	fmt.Println("Testing resolveReplicaAncestor marks backend ERR when BackingImageGet fails")

	e := NewEngine("engine-a", "vol-a", lhtypes.FrontendSPDKTCPBlockdev, commonnet.IPFamilyUnspecified, 10, make(chan interface{}, 1), defaultTestSnapshotMaxCount, nil)
	u := newFakeBackend("r1", "10.0.0.1:1234")
	u.SetMode(lhtypes.ModeRW)
	u.BackingImageGetErr = errors.New("backing image not found")
	view := &BackendView{
		BackingImageName: "ubuntu-22.04",
		LvsUUID:          "lvs-uuid-1",
		Head:             &api.Lvol{Name: "vol-head", Parent: "bi-snap"},
		Snapshots:        map[string]*api.Lvol{},
	}

	_, _, _, ok := e.resolveReplicaAncestor("r1", view, u, false, false)
	c.Assert(ok, Equals, false)
	c.Assert(u.Mode(), Equals, lhtypes.Mode(lhtypes.ModeERR))
}

func (s *TestSuite) TestNvmeIOPathIsUsable(c *C) {
	fmt.Println("Testing nvmeIOPathIsUsable path state interpretation")

	type testCase struct {
		connected  bool
		accessible bool
		state      spdktypes.BdevNvmeQpairState
		expected   bool
	}
	testCases := map[string]testCase{
		"connected with enabled qpair is usable": {
			connected:  true,
			accessible: true,
			state:      spdktypes.BdevNvmeQpairStateEnabled,
			expected:   true,
		},
		"connected with connected qpair is usable": {
			connected:  true,
			accessible: true,
			state:      spdktypes.BdevNvmeQpairStateConnected,
			expected:   true,
		},
		"connected without reported qpair state falls back to the connected and accessible flags": {
			connected:  true,
			accessible: true,
			state:      "",
			expected:   true,
		},
		"qpair stuck in connecting is not usable": {
			connected:  true,
			accessible: true,
			state:      spdktypes.BdevNvmeQpairStateConnecting,
			expected:   false,
		},
		"disconnected qpair is not usable": {
			connected:  true,
			accessible: true,
			state:      spdktypes.BdevNvmeQpairStateDisconnected,
			expected:   false,
		},
		"not connected is never usable": {
			connected:  false,
			accessible: true,
			state:      spdktypes.BdevNvmeQpairStateEnabled,
			expected:   false,
		},
		"inaccessible namespace is not usable": {
			connected:  true,
			accessible: false,
			state:      spdktypes.BdevNvmeQpairStateEnabled,
			expected:   false,
		},
	}
	for testName, tc := range testCases {
		c.Logf("testing nvmeIOPathIsUsable.%v", testName)
		ioPath := spdktypes.BdevNvmeIoPath{Connected: tc.connected, Accessible: tc.accessible, State: tc.state}
		c.Assert(nvmeIOPathIsUsable(ioPath), Equals, tc.expected)
	}
}

func (s *TestSuite) TestNvmeEveryPollGroupHasUsableIOPath(c *C) {
	fmt.Println("Testing nvmeEveryPollGroupHasUsableIOPath requires a usable path on every reactor")

	usablePath := spdktypes.BdevNvmeIoPath{Connected: true, Accessible: true, State: spdktypes.BdevNvmeQpairStateEnabled}
	unusablePath := spdktypes.BdevNvmeIoPath{Connected: false, Accessible: true, State: spdktypes.BdevNvmeQpairStateDisconnected}

	type testCase struct {
		pollGroups     []spdktypes.BdevNvmePollGroupIoPaths
		expectedUsable bool
		expectedDetail string
	}
	testCases := map[string]testCase{
		"every reactor has a usable path": {
			pollGroups: []spdktypes.BdevNvmePollGroupIoPaths{
				{Thread: "nvmf_tgt_poll_group_0", IoPaths: []spdktypes.BdevNvmeIoPath{usablePath}},
				{Thread: "nvmf_tgt_poll_group_1", IoPaths: []spdktypes.BdevNvmeIoPath{usablePath}},
			},
			expectedUsable: true,
		},
		"one usable reactor does not mask an unusable one": {
			pollGroups: []spdktypes.BdevNvmePollGroupIoPaths{
				{Thread: "nvmf_tgt_poll_group_0", IoPaths: []spdktypes.BdevNvmeIoPath{usablePath}},
				{Thread: "nvmf_tgt_poll_group_1", IoPaths: []spdktypes.BdevNvmeIoPath{unusablePath}},
			},
			expectedUsable: false,
			expectedDetail: `thread=nvmf_tgt_poll_group_1: connected=false accessible=true qpair_state="DISCONNECTED"`,
		},
		"a reactor with one unusable and one usable path is usable": {
			pollGroups: []spdktypes.BdevNvmePollGroupIoPaths{
				{Thread: "nvmf_tgt_poll_group_0", IoPaths: []spdktypes.BdevNvmeIoPath{unusablePath, usablePath}},
			},
			expectedUsable: true,
		},
		"a reactor without paths for the bdev is skipped": {
			pollGroups: []spdktypes.BdevNvmePollGroupIoPaths{
				{Thread: "nvmf_tgt_poll_group_0", IoPaths: []spdktypes.BdevNvmeIoPath{usablePath}},
				{Thread: "app_thread"},
			},
			expectedUsable: true,
		},
		"no reactor has paths for the bdev": {
			pollGroups: []spdktypes.BdevNvmePollGroupIoPaths{
				{Thread: "app_thread"},
			},
			expectedUsable: false,
			expectedDetail: "no I/O paths",
		},
		"no poll groups": {
			expectedUsable: false,
			expectedDetail: "no I/O paths",
		},
	}
	for testName, tc := range testCases {
		c.Logf("testing nvmeEveryPollGroupHasUsableIOPath.%v", testName)
		usable, detail := nvmeEveryPollGroupHasUsableIOPath(tc.pollGroups)
		c.Assert(usable, Equals, tc.expectedUsable)
		c.Assert(detail, Equals, tc.expectedDetail)
	}
}

func (s *TestSuite) TestIdleTimerExpiresAfterTimeout(c *C) {
	fmt.Println("Testing idleTimer expires only after the timeout passes without a new block report")

	base := time.Date(2026, time.September, 4, 0, 0, 0, 0, time.UTC)
	timeout := 10 * time.Minute
	timer := newIdleTimer(timeout, base)

	// No block reported yet: the clock runs from construction.
	idleFor, expired := timer.check(0, base)
	c.Assert(expired, Equals, false)
	c.Assert(idleFor, Equals, time.Duration(0))

	// Exactly at the timeout has not expired.
	idleFor, expired = timer.check(0, base.Add(timeout))
	c.Assert(expired, Equals, false)
	c.Assert(idleFor, Equals, timeout)

	// One tick past the timeout has expired.
	idleFor, expired = timer.check(0, base.Add(timeout+time.Nanosecond))
	c.Assert(expired, Equals, true)
	c.Assert(idleFor, Equals, timeout+time.Nanosecond)

	// A new block report restarts the timer.
	_, expired = timer.check(1, base.Add(timeout+time.Minute))
	c.Assert(expired, Equals, false)
	idleFor, expired = timer.check(1, base.Add(timeout+2*time.Minute))
	c.Assert(expired, Equals, false)
	c.Assert(idleFor, Equals, time.Minute)
}

func (s *TestSuite) TestWaitForRestoreCompleteAbortsIdleRestore(c *C) {
	fmt.Println("Testing waitForRestoreComplete aborts a restore that reports no block completion")

	originalInterval := restorePeriodicRefreshInterval
	originalIdleTimeout := restoreIdleTimeout
	defer func() {
		restorePeriodicRefreshInterval = originalInterval
		restoreIdleTimeout = originalIdleTimeout
	}()
	restorePeriodicRefreshInterval = 5 * time.Millisecond
	restoreIdleTimeout = 30 * time.Millisecond

	e := NewEngine("engine-a", "vol-a", lhtypes.FrontendEmpty, commonnet.IPFamilyUnspecified, 10, make(chan interface{}, 1), defaultTestSnapshotMaxCount, nil)
	// Attribution must skip ERR backends and backends without an attached
	// bdev, so the nil SPDK client is never dialed.
	erroredBackend := newFakeBackend("replica-err", "10.0.0.1:1234")
	erroredBackend.SetMode(lhtypes.ModeERR)
	unattachedBackend := newFakeBackend("replica-no-bdev", "10.0.0.2:1234")
	unattachedBackend.SetMode(lhtypes.ModeRW)
	e.backends = map[string]Backend{
		"replica-err":     erroredBackend,
		"replica-no-bdev": unattachedBackend,
	}
	e.restore = NewEngineRestore(nil, "s3://backupbucket@us-east-1/backupstore?backup=backup-a&volume=vol-a", "backup-a", e, nil)

	err := e.waitForRestoreComplete(nil)

	c.Assert(err, NotNil)
	c.Assert(strings.Contains(err.Error(), "no block completed"), Equals, true)
	// The idle abort could not be attributed to a replica, so the error stays
	// at the engine level.
	c.Assert(e.restore.ErrorSourceReplicaName, Equals, "")
}

func (s *TestSuite) TestWaitForRestoreCompleteStaysAliveWhileBlocksComplete(c *C) {
	fmt.Println("Testing waitForRestoreComplete does not abort while blocks complete at an unchanged percentage")

	originalInterval := restorePeriodicRefreshInterval
	originalIdleTimeout := restoreIdleTimeout
	defer func() {
		restorePeriodicRefreshInterval = originalInterval
		restoreIdleTimeout = originalIdleTimeout
	}()
	restorePeriodicRefreshInterval = 5 * time.Millisecond
	// Reports arrive every 5 ms, so the 100 ms timeout leaves a wide margin
	// for goroutine scheduling delays on a loaded CI runner.
	restoreIdleTimeout = 100 * time.Millisecond

	e := NewEngine("engine-a", "vol-a", lhtypes.FrontendEmpty, commonnet.IPFamilyUnspecified, 10, make(chan interface{}, 1), defaultTestSnapshotMaxCount, nil)
	e.restore = NewEngineRestore(nil, "s3://backupbucket@us-east-1/backupstore?backup=backup-a&volume=vol-a", "backup-a", e, nil)

	// An incremental restore of a large volume reports every written block at
	// 0% because backupstore divides by the block count of both backups. The
	// watchdog must treat those reports as progress and run for several
	// timeouts without aborting.
	done := make(chan struct{})
	go func() {
		defer close(done)
		for i := 0; i < 60; i++ {
			time.Sleep(5 * time.Millisecond)
			e.restore.UpdateRestoreStatus("", 0, nil)
		}
		e.restore.UpdateRestoreStatus("", 100, nil)
	}()

	c.Assert(e.waitForRestoreComplete(nil), IsNil)
	<-done
}

func (s *TestSuite) TestWaitForRestoreCompleteReturnsOnFullProgress(c *C) {
	fmt.Println("Testing waitForRestoreComplete returns nil once progress reaches 100")

	originalInterval := restorePeriodicRefreshInterval
	defer func() {
		restorePeriodicRefreshInterval = originalInterval
	}()
	restorePeriodicRefreshInterval = 5 * time.Millisecond

	e := NewEngine("engine-a", "vol-a", lhtypes.FrontendEmpty, commonnet.IPFamilyUnspecified, 10, make(chan interface{}, 1), defaultTestSnapshotMaxCount, nil)
	e.restore = NewEngineRestore(nil, "s3://backupbucket@us-east-1/backupstore?backup=backup-a&volume=vol-a", "backup-a", e, nil)
	e.restore.UpdateRestoreStatus("", 100, nil)

	c.Assert(e.waitForRestoreComplete(nil), IsNil)
}

func (s *TestSuite) TestWaitForRestoreCompleteFailsOnErrorAtFullProgress(c *C) {
	fmt.Println("Testing waitForRestoreComplete returns the error when progress reaches 100 with an error")

	originalInterval := restorePeriodicRefreshInterval
	defer func() {
		restorePeriodicRefreshInterval = originalInterval
	}()
	restorePeriodicRefreshInterval = 5 * time.Millisecond

	e := NewEngine("engine-a", "vol-a", lhtypes.FrontendEmpty, commonnet.IPFamilyUnspecified, 10, make(chan interface{}, 1), defaultTestSnapshotMaxCount, nil)
	e.restore = NewEngineRestore(nil, "s3://backupbucket@us-east-1/backupstore?backup=backup-a&volume=vol-a", "backup-a", e, nil)
	// backupstore reports a failed device sync or close together with
	// progress 100 once all blocks were written.
	e.restore.UpdateRestoreStatus("", 100, errors.New("failed to sync NVMe device"))

	err := e.waitForRestoreComplete(nil)

	c.Assert(err, NotNil)
	c.Assert(strings.Contains(err.Error(), "failed to sync NVMe device"), Equals, true)
}

func (s *TestSuite) TestWaitForRestoreCompleteAttributesErrorToBrokenReplica(c *C) {
	fmt.Println("Testing waitForRestoreComplete attributes a restore error to the replica without a usable I/O path")

	originalInterval := restorePeriodicRefreshInterval
	originalListNvmeIOPathsFn := listNvmeIOPathsFn
	defer func() {
		restorePeriodicRefreshInterval = originalInterval
		listNvmeIOPathsFn = originalListNvmeIOPathsFn
	}()
	restorePeriodicRefreshInterval = 5 * time.Millisecond
	listNvmeIOPathsFn = func(*spdkclient.Client) ([]spdktypes.BdevNvmePollGroupIoPaths, error) {
		return newTestPollGroupIOPaths(map[string]bool{"bdev-a": true, "bdev-b": false}), nil
	}

	e := NewEngine("engine-a", "vol-a", lhtypes.FrontendEmpty, commonnet.IPFamilyUnspecified, 10, make(chan interface{}, 1), defaultTestSnapshotMaxCount, nil)
	e.backends = map[string]Backend{}
	for _, name := range []string{"a", "b"} {
		backend := newFakeBackend("replica-"+name, "10.0.0.1:1234")
		backend.SetMode(lhtypes.ModeRW)
		backend.SetBdevName("bdev-" + name)
		e.backends["replica-"+name] = backend
	}
	e.restore = NewEngineRestore(nil, "s3://backupbucket@us-east-1/backupstore?backup=backup-a&volume=vol-a", "backup-a", e, nil)
	// A broken replica path surfaces as a write error from backupstore.
	e.restore.UpdateRestoreStatus("", 42, errors.New("failed to write block: input/output error"))

	err := e.waitForRestoreComplete(nil)

	c.Assert(err, NotNil)
	c.Assert(strings.Contains(err.Error(), "input/output error"), Equals, true)
	c.Assert(e.restore.ErrorSourceReplicaName, Equals, "replica-b")
}

func (s *TestSuite) TestEngineRestoreCloseVolumeDevReturnsSyncError(c *C) {
	fmt.Println("Testing EngineRestore.CloseVolumeDev returns the sync error and still closes the device")

	// A pipe cannot be synced, so Sync fails with EINVAL while Close succeeds.
	readEnd, writeEnd, err := os.Pipe()
	c.Assert(err, IsNil)
	defer func() { _ = readEnd.Close() }()

	e := NewEngine("engine-a", "vol-a", lhtypes.FrontendEmpty, commonnet.IPFamilyUnspecified, 10, make(chan interface{}, 1), defaultTestSnapshotMaxCount, nil)
	r := NewEngineRestore(nil, "s3://backupbucket@us-east-1/backupstore?backup=backup-a&volume=vol-a", "backup-a", e, nil)

	err = r.CloseVolumeDev(writeEnd)

	c.Assert(err, NotNil)
	c.Assert(strings.Contains(err.Error(), "failed to sync"), Equals, true)
	// The device was closed despite the sync failure.
	c.Assert(errors.Is(writeEnd.Close(), os.ErrClosed), Equals, true)
}

func (s *TestSuite) TestEngineRestoreCloseVolumeDevReturnsCloseError(c *C) {
	fmt.Println("Testing EngineRestore.CloseVolumeDev reports both the sync and the close error")

	f, err := os.CreateTemp(c.MkDir(), "voldev")
	c.Assert(err, IsNil)
	c.Assert(f.Close(), IsNil)

	e := NewEngine("engine-a", "vol-a", lhtypes.FrontendEmpty, commonnet.IPFamilyUnspecified, 10, make(chan interface{}, 1), defaultTestSnapshotMaxCount, nil)
	r := NewEngineRestore(nil, "s3://backupbucket@us-east-1/backupstore?backup=backup-a&volume=vol-a", "backup-a", e, nil)

	err = r.CloseVolumeDev(f)

	c.Assert(err, NotNil)
	c.Assert(strings.Contains(err.Error(), "failed to sync"), Equals, true)
	c.Assert(strings.Contains(err.Error(), "failed to close"), Equals, true)
}

func (s *TestSuite) TestEngineRestoreCloseVolumeDevSucceeds(c *C) {
	fmt.Println("Testing EngineRestore.CloseVolumeDev returns nil when sync and close succeed")

	f, err := os.CreateTemp(c.MkDir(), "voldev")
	c.Assert(err, IsNil)

	e := NewEngine("engine-a", "vol-a", lhtypes.FrontendEmpty, commonnet.IPFamilyUnspecified, 10, make(chan interface{}, 1), defaultTestSnapshotMaxCount, nil)
	r := NewEngineRestore(nil, "s3://backupbucket@us-east-1/backupstore?backup=backup-a&volume=vol-a", "backup-a", e, nil)

	c.Assert(r.CloseVolumeDev(f), IsNil)
	c.Assert(errors.Is(f.Close(), os.ErrClosed), Equals, true)
}

// newRevertBaselineTestEngine returns an engine whose previous restore cycle
// ended in the given state with the given baseline snapshot and LastRestored
// set to "backup-a". volumeDevOpened says whether that cycle opened the
// restore device. The returned slice records every snapshot name passed to
// the revert hook; the returned function restores the hook.
func newRevertBaselineTestEngine(state btypes.ProgressState, snapshotName string, volumeDevOpened bool, revertErr error) (*Engine, *[]string, func()) {
	e := NewEngine("engine-a", "vol-a", lhtypes.FrontendEmpty, commonnet.IPFamilyUnspecified, 10, make(chan interface{}, 1), defaultTestSnapshotMaxCount, nil)
	e.State = lhtypes.InstanceStateRunning
	e.restore = NewEngineRestore(nil, "s3://backupbucket@us-east-1/backupstore?backup=backup-b&volume=vol-a", "backup-b", e, nil)
	e.restore.State = state
	e.restore.SnapshotName = snapshotName
	e.restore.LastRestored = "backup-a"
	e.restore.volumeDevOpened = volumeDevOpened

	reverted := &[]string{}
	originalSnapshotRevertFn := snapshotRevertFn
	snapshotRevertFn = func(_ *Engine, _ *spdkclient.Client, name string) error {
		*reverted = append(*reverted, name)
		return revertErr
	}

	return e, reverted, func() { snapshotRevertFn = originalSnapshotRevertFn }
}

func (s *TestSuite) TestRevertRestoreBaselineRevertsAfterFailedWritePhase(c *C) {
	fmt.Println("Testing revertRestoreBaseline reverts the head when the failed cycle opened the restore device")

	for _, state := range []btypes.ProgressState{btypes.ProgressStateError, btypes.ProgressStateCanceled} {
		e, reverted, restoreHook := newRevertBaselineTestEngine(state, "restore-snap-a", true, nil)

		err := e.revertRestoreBaseline(nil)

		c.Assert(err, IsNil)
		c.Assert(*reverted, DeepEquals, []string{"restore-snap-a"})
		// The head is back on the baseline, so the next restore stays
		// incremental and a retry that fails before writing does not revert again.
		c.Assert(e.restore.LastRestored, Equals, "backup-a")
		c.Assert(e.restore.volumeDevOpened, Equals, false)
		restoreHook()
	}
}

func (s *TestSuite) TestRevertRestoreBaselineRevertsAgainAfterConsecutiveFailedWritePhases(c *C) {
	fmt.Println("Testing revertRestoreBaseline reverts to the same baseline after two consecutive failed write phases")

	e, reverted, restoreHook := newRevertBaselineTestEngine(btypes.ProgressStateError, "restore-snap-a", true, nil)
	defer restoreHook()
	e.backends = map[string]Backend{
		"replica-1": newTestReplicaBackend("replica-1", "10.0.0.1:1234", lhtypes.ModeRW),
	}

	// First retry: revert, then prepare replaces the errored restore object.
	c.Assert(e.revertRestoreBaseline(nil), IsNil)
	e.Lock()
	_, err := e.backupRestorePrepare(nil, "s3://backupbucket@us-east-1/backupstore?backup=backup-c&volume=vol-a", nil, nil)
	e.Unlock()
	c.Assert(err, IsNil)

	// That retry opens the device and fails too.
	e.IsRestoring = false
	e.restore.Lock()
	e.restore.volumeDevOpened = true
	e.restore.State = btypes.ProgressStateError
	e.restore.Unlock()

	// Second retry must revert to the same baseline.
	c.Assert(e.revertRestoreBaseline(nil), IsNil)
	c.Assert(*reverted, DeepEquals, []string{"restore-snap-a", "restore-snap-a"})
}

func (s *TestSuite) TestRevertRestoreBaselineSkipsWhenNoRevertIsNeeded(c *C) {
	fmt.Println("Testing revertRestoreBaseline does nothing when the head does not need a revert")

	type testCase struct {
		state           btypes.ProgressState
		snapshotName    string
		volumeDevOpened bool
		setup           func(e *Engine)
	}
	testCases := map[string]testCase{
		"previous cycle never opened the restore device": {
			state:           btypes.ProgressStateError,
			snapshotName:    "restore-snap-a",
			volumeDevOpened: false,
		},
		"previous cycle completed even though it opened the device": {
			state:           btypes.ProgressStateComplete,
			snapshotName:    "restore-snap-a",
			volumeDevOpened: true,
		},
		"failed first restore has no baseline snapshot": {
			state:           btypes.ProgressStateError,
			snapshotName:    "",
			volumeDevOpened: true,
		},
		"a restore is in progress": {
			state:           btypes.ProgressStateError,
			snapshotName:    "restore-snap-a",
			volumeDevOpened: true,
			setup:           func(e *Engine) { e.IsRestoring = true },
		},
		"a replica is rebuilding but the head is clean": {
			state:           btypes.ProgressStateError,
			snapshotName:    "restore-snap-a",
			volumeDevOpened: false,
			setup: func(e *Engine) {
				e.backends = map[string]Backend{
					"replica-1": newTestReplicaBackend("replica-1", "10.0.0.1:1234", lhtypes.ModeWO),
				}
			},
		},
	}
	for testName, tc := range testCases {
		c.Logf("testing revertRestoreBaseline.%v", testName)

		e, reverted, restoreHook := newRevertBaselineTestEngine(tc.state, tc.snapshotName, tc.volumeDevOpened, nil)
		if tc.setup != nil {
			tc.setup(e)
		}

		c.Assert(e.revertRestoreBaseline(nil), IsNil)
		c.Assert(len(*reverted), Equals, 0)
		c.Assert(e.restore.LastRestored, Equals, "backup-a")
		restoreHook()
	}
}

func (s *TestSuite) TestRevertRestoreBaselineFailureForcesFullRestore(c *C) {
	fmt.Println("Testing a failed revert fails once, then the next attempt skips the revert and runs a full restore")

	// The baseline snapshot creation is best-effort, so the recorded name may
	// not exist on the replicas; the revert precheck then fails like this on
	// every attempt.
	revertErr := errors.New("replica replica-a does not contain the reverting snapshot restore-snap-a")
	e, reverted, restoreHook := newRevertBaselineTestEngine(btypes.ProgressStateError, "restore-snap-a", true, revertErr)
	defer restoreHook()

	err := e.revertRestoreBaseline(nil)

	c.Assert(err, NotNil)
	c.Assert(strings.Contains(err.Error(), "does not contain the reverting snapshot"), Equals, true)
	c.Assert(strings.Contains(err.Error(), "the next restore will be a full restore"), Equals, true)
	c.Assert(*reverted, DeepEquals, []string{"restore-snap-a"})
	c.Assert(e.restore.LastRestored, Equals, "")
	c.Assert(e.restore.volumeDevOpened, Equals, false)
	// The stale snapshot is still deleted by the next completed restore.
	c.Assert(e.restore.SnapshotName, Equals, "restore-snap-a")

	// The next attempt must not fail the same way again.
	c.Assert(e.revertRestoreBaseline(nil), IsNil)
	c.Assert(*reverted, DeepEquals, []string{"restore-snap-a"})
}

func (s *TestSuite) TestRevertRestoreBaselineWaitsForRebuildingReplica(c *C) {
	fmt.Println("Testing revertRestoreBaseline returns an error and changes nothing while a replica is rebuilding")

	e, reverted, restoreHook := newRevertBaselineTestEngine(btypes.ProgressStateError, "restore-snap-a", true, nil)
	defer restoreHook()
	e.backends = map[string]Backend{
		"replica-1": newTestReplicaBackend("replica-1", "10.0.0.1:1234", lhtypes.ModeRW),
		"replica-2": newTestReplicaBackend("replica-2", "10.0.0.2:1234", lhtypes.ModeWO),
	}

	err := e.revertRestoreBaseline(nil)

	c.Assert(err, NotNil)
	c.Assert(strings.Contains(err.Error(), "replica replica-2 is still rebuilding"), Equals, true)
	c.Assert(len(*reverted), Equals, 0)
	c.Assert(e.restore.LastRestored, Equals, "backup-a")
	c.Assert(e.restore.SnapshotName, Equals, "restore-snap-a")
	c.Assert(e.restore.volumeDevOpened, Equals, true)
}

func (s *TestSuite) TestRevertRestoreBaselineWaitsForRunningEngine(c *C) {
	fmt.Println("Testing revertRestoreBaseline returns an error and changes nothing while the engine is not running")

	e, reverted, restoreHook := newRevertBaselineTestEngine(btypes.ProgressStateError, "restore-snap-a", true, nil)
	defer restoreHook()
	e.State = lhtypes.InstanceStateError

	err := e.revertRestoreBaseline(nil)

	c.Assert(err, NotNil)
	c.Assert(strings.Contains(err.Error(), "engine engine-a is in state error"), Equals, true)
	c.Assert(len(*reverted), Equals, 0)
	c.Assert(e.restore.LastRestored, Equals, "backup-a")
	c.Assert(e.restore.SnapshotName, Equals, "restore-snap-a")
	c.Assert(e.restore.volumeDevOpened, Equals, true)
}

func (s *TestSuite) TestEngineRestoreStartNewRestoreResetsVolumeDevOpened(c *C) {
	fmt.Println("Testing StartNewRestore resets volumeDevOpened for the next cycle")

	e := NewEngine("engine-a", "vol-a", lhtypes.FrontendEmpty, commonnet.IPFamilyUnspecified, 10, make(chan interface{}, 1), defaultTestSnapshotMaxCount, nil)
	r := NewEngineRestore(nil, "s3://backupbucket@us-east-1/backupstore?backup=backup-a&volume=vol-a", "backup-a", e, nil)
	r.volumeDevOpened = true

	r.StartNewRestore("s3://backupbucket@us-east-1/backupstore?backup=backup-b&volume=vol-a", "backup-b", true)

	c.Assert(r.volumeDevOpened, Equals, false)
}

func (s *TestSuite) TestPreflightReplicaIOPathsForRestorePassesWithoutCandidates(c *C) {
	fmt.Println("Testing preflightReplicaIOPathsForRestore passes when no replica bdev is eligible for inspection")

	e := NewEngine("engine-a", "vol-a", lhtypes.FrontendEmpty, commonnet.IPFamilyUnspecified, 10, make(chan interface{}, 1), defaultTestSnapshotMaxCount, nil)
	// The preflight must skip ERR backends and backends without an attached
	// bdev, so the nil SPDK client is never dialed.
	erroredBackend := newFakeBackend("replica-err", "10.0.0.1:1234")
	erroredBackend.SetMode(lhtypes.ModeERR)
	unattachedBackend := newFakeBackend("replica-no-bdev", "10.0.0.2:1234")
	unattachedBackend.SetMode(lhtypes.ModeRW)
	e.backends = map[string]Backend{
		"replica-err":     erroredBackend,
		"replica-no-bdev": unattachedBackend,
	}

	replicaName, err := e.preflightReplicaIOPathsForRestore(nil)

	c.Assert(err, IsNil)
	c.Assert(replicaName, Equals, "")
}

// newTestPollGroupIOPaths builds a bdev_nvme_get_io_paths response with one
// poll group that holds one path per bdev. The map value says whether the
// bdev's path is usable.
func newTestPollGroupIOPaths(usableByBdev map[string]bool) []spdktypes.BdevNvmePollGroupIoPaths {
	pollGroup := spdktypes.BdevNvmePollGroupIoPaths{Thread: "nvmf_tgt_poll_group_0"}
	for bdevName, usable := range usableByBdev {
		state := spdktypes.BdevNvmeQpairStateEnabled
		if !usable {
			state = spdktypes.BdevNvmeQpairStateDisconnected
		}
		pollGroup.IoPaths = append(pollGroup.IoPaths, spdktypes.BdevNvmeIoPath{
			BdevName:   bdevName,
			Connected:  usable,
			Accessible: true,
			State:      state,
		})
	}
	return []spdktypes.BdevNvmePollGroupIoPaths{pollGroup}
}

// newPreflightTestEngine returns an engine with two RW replicas whose bdevs
// are "bdev-a" and "bdev-b", and shortens the preflight retry loop. The
// returned function restores the package-level settings it changed.
func newPreflightTestEngine() (*Engine, func()) {
	originalListNvmeIOPathsFn := listNvmeIOPathsFn
	originalInterval := restorePreflightRetryInterval
	originalTimeout := restorePreflightTimeout
	restorePreflightRetryInterval = time.Millisecond
	restorePreflightTimeout = 5 * time.Millisecond

	e := NewEngine("engine-a", "vol-a", lhtypes.FrontendEmpty, commonnet.IPFamilyUnspecified, 10, make(chan interface{}, 1), defaultTestSnapshotMaxCount, nil)
	e.backends = map[string]Backend{}
	for _, name := range []string{"a", "b"} {
		backend := newFakeBackend("replica-"+name, "10.0.0.1:1234")
		backend.SetMode(lhtypes.ModeRW)
		backend.SetBdevName("bdev-" + name)
		e.backends["replica-"+name] = backend
	}

	return e, func() {
		listNvmeIOPathsFn = originalListNvmeIOPathsFn
		restorePreflightRetryInterval = originalInterval
		restorePreflightTimeout = originalTimeout
	}
}

func (s *TestSuite) TestPreflightReplicaIOPathsForRestorePassesWhenAllPathsUsable(c *C) {
	fmt.Println("Testing preflightReplicaIOPathsForRestore passes when every replica has a usable I/O path")

	e, restore := newPreflightTestEngine()
	defer restore()
	listNvmeIOPathsFn = func(*spdkclient.Client) ([]spdktypes.BdevNvmePollGroupIoPaths, error) {
		return newTestPollGroupIOPaths(map[string]bool{"bdev-a": true, "bdev-b": true}), nil
	}

	replicaName, err := e.preflightReplicaIOPathsForRestore(nil)

	c.Assert(err, IsNil)
	c.Assert(replicaName, Equals, "")
}

func (s *TestSuite) TestPreflightReplicaIOPathsForRestoreFailsClosedOnInspectionError(c *C) {
	fmt.Println("Testing preflightReplicaIOPathsForRestore fails without a replica attribution when no I/O path state can be read")

	e, restore := newPreflightTestEngine()
	defer restore()
	listNvmeIOPathsFn = func(*spdkclient.Client) ([]spdktypes.BdevNvmePollGroupIoPaths, error) {
		return nil, fmt.Errorf("rpc failed")
	}

	replicaName, err := e.preflightReplicaIOPathsForRestore(nil)

	// The path state is unknown, so the restore must not start. No replica is
	// known to be broken, so the error stays at the engine level.
	c.Assert(err, NotNil)
	c.Assert(strings.Contains(err.Error(), "cannot verify the replica NVMe I/O paths"), Equals, true)
	c.Assert(strings.Contains(err.Error(), "failed to query NVMe I/O paths"), Equals, true)
	c.Assert(replicaName, Equals, "")
}

func (s *TestSuite) TestPreflightReplicaIOPathsForRestoreAttributesBrokenReplica(c *C) {
	fmt.Println("Testing preflightReplicaIOPathsForRestore attributes the failure to the replica without a usable I/O path")

	e, restore := newPreflightTestEngine()
	defer restore()
	listNvmeIOPathsFn = func(*spdkclient.Client) ([]spdktypes.BdevNvmePollGroupIoPaths, error) {
		return newTestPollGroupIOPaths(map[string]bool{"bdev-a": true, "bdev-b": false}), nil
	}

	replicaName, err := e.preflightReplicaIOPathsForRestore(nil)

	c.Assert(err, NotNil)
	c.Assert(strings.Contains(err.Error(), "replica-b has no usable NVMe I/O path"), Equals, true)
	c.Assert(replicaName, Equals, "replica-b")
}

func (s *TestSuite) TestPreflightReplicaIOPathsForRestoreSkipsLocalBackend(c *C) {
	fmt.Println("Testing preflightReplicaIOPathsForRestore skips a local backend, which has no NVMe I/O path")

	e, restore := newPreflightTestEngine()
	defer restore()
	// replica-a is a local lvol, so SPDK lists no NVMe I/O path for it.
	e.backends["replica-a"].(*fakeBackend).localBdevName = "bdev-a"
	listNvmeIOPathsFn = func(*spdkclient.Client) ([]spdktypes.BdevNvmePollGroupIoPaths, error) {
		return newTestPollGroupIOPaths(map[string]bool{"bdev-b": true}), nil
	}

	replicaName, err := e.preflightReplicaIOPathsForRestore(nil)

	c.Assert(err, IsNil)
	c.Assert(replicaName, Equals, "")
}

func (s *TestSuite) TestNvmeIOPathsOfBdev(c *C) {
	fmt.Println("Testing nvmeIOPathsOfBdev keeps only the paths of the given bdev in every poll group")

	pathA := spdktypes.BdevNvmeIoPath{BdevName: "bdev-a", Connected: true}
	pathB := spdktypes.BdevNvmeIoPath{BdevName: "bdev-b", Connected: false}
	pollGroups := []spdktypes.BdevNvmePollGroupIoPaths{
		{Thread: "nvmf_tgt_poll_group_0", IoPaths: []spdktypes.BdevNvmeIoPath{pathA, pathB}},
		{Thread: "nvmf_tgt_poll_group_1", IoPaths: []spdktypes.BdevNvmeIoPath{pathB}},
		{Thread: "app_thread"},
	}

	c.Assert(nvmeIOPathsOfBdev(pollGroups, "bdev-a"), DeepEquals, []spdktypes.BdevNvmePollGroupIoPaths{
		{Thread: "nvmf_tgt_poll_group_0", IoPaths: []spdktypes.BdevNvmeIoPath{pathA}},
		{Thread: "nvmf_tgt_poll_group_1"},
		{Thread: "app_thread"},
	})
	c.Assert(nvmeIOPathsOfBdev(pollGroups, "bdev-b"), DeepEquals, []spdktypes.BdevNvmePollGroupIoPaths{
		{Thread: "nvmf_tgt_poll_group_0", IoPaths: []spdktypes.BdevNvmeIoPath{pathB}},
		{Thread: "nvmf_tgt_poll_group_1", IoPaths: []spdktypes.BdevNvmeIoPath{pathB}},
		{Thread: "app_thread"},
	})
	// A bdev without paths yields poll groups without paths, which
	// nvmeEveryPollGroupHasUsableIOPath reports as "no I/O paths".
	usable, detail := nvmeEveryPollGroupHasUsableIOPath(nvmeIOPathsOfBdev(pollGroups, "bdev-c"))
	c.Assert(usable, Equals, false)
	c.Assert(detail, Equals, "no I/O paths")
}
