package spdk

import (
	"github.com/longhorn/go-spdk-helper/pkg/initiator"

	lhtypes "github.com/longhorn/longhorn-spdk-engine/pkg/types"

	. "gopkg.in/check.v1"
)

func (s *TestSuite) TestRecoverFromHostBlockdevFailsOnSuspendedDmDevice(c *C) {
	ef := NewEngineFrontend("ef-block-suspended", "engine-s", "vol-s",
		lhtypes.FrontendSPDKTCPBlockdev, 1048576, 0, 0, make(chan interface{}, 1), nil)
	ef.metadataDir = c.MkDir()
	ef.NvmeTcpFrontend.TargetIP = "10.0.0.9"
	ef.NvmeTcpFrontend.TargetPort = 4420
	ef.getInitiatorEndpointFn = func() string { return "/dev/longhorn/vol-s" }
	ef.checkTargetReachableFn = func(address string) error { return nil }
	ef.loadInitiatorNVMeDeviceInfoFn = func(transportAddress, transportServiceID, subsystemNQN string) error { return nil }
	ef.loadInitiatorEndpointFn = func(dmDeviceIsBusy bool) error { return nil }
	ef.isDmDeviceSuspendedFn = func(i *initiator.Initiator) (bool, error) { return true, nil }

	err := ef.RecoverFromHost(nil)
	c.Assert(err, ErrorMatches, ".*is suspended.*")
	c.Assert(ef.Get().State, Equals, string(lhtypes.InstanceStateError))
}
