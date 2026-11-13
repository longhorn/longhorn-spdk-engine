package spdk

import (
	"strings"

	. "gopkg.in/check.v1"

	commonnet "github.com/longhorn/go-common-libs/net"
	spdktypes "github.com/longhorn/go-spdk-helper/pkg/spdk/types"

	lhtypes "github.com/longhorn/longhorn-spdk-engine/pkg/types"
)

// A re-created target must not reuse the controller ID of the stale controller a host
// may still hold for the same subsystem, or the connect is rejected with
// "Duplicate cntlid".
func (s *TestSuite) TestGetTargetCntlid(c *C) {
	const oldIP, newIP = "10.42.1.21", "10.42.1.27"

	c.Assert(getTargetCntlid(oldIP, 20006), Not(Equals), getTargetCntlid(oldIP, 20011))
	c.Assert(getTargetCntlid(oldIP, 20006), Not(Equals), getTargetCntlid(newIP, 20006))

	// Re-exposing the same address during an expansion must keep the session.
	c.Assert(getTargetCntlid(newIP, 20011), Equals, getTargetCntlid(newIP, 20011))

	for _, port := range []int32{1, 20006, 20011, 65535} {
		cntlid := getTargetCntlid(newIP, port)
		c.Assert(cntlid >= 1, Equals, true)
		c.Assert(cntlid <= maxValidCntlid, Equals, true)
	}
}

func (s *TestSuite) TestGetExposedPort(c *C) {
	testCases := []struct {
		name         string
		subsystem    spdktypes.NvmfSubsystem
		expectedPort int32
		expectError  bool
	}{
		{
			name: "IPv4 TCP listener returns correct port",
			subsystem: spdktypes.NvmfSubsystem{
				ListenAddresses: []spdktypes.NvmfSubsystemListenAddress{{
					Trtype:  spdktypes.NvmeTransportTypeTCP,
					Adrfam:  spdktypes.NvmeAddressFamilyIPv4,
					Trsvcid: "20001",
				}},
			},
			expectedPort: 20001,
			expectError:  false,
		},
		{
			name: "IPv6 TCP listener returns correct port",
			subsystem: spdktypes.NvmfSubsystem{
				ListenAddresses: []spdktypes.NvmfSubsystemListenAddress{{
					Trtype:  spdktypes.NvmeTransportTypeTCP,
					Adrfam:  spdktypes.NvmeAddressFamilyIPv6,
					Trsvcid: "20002",
				}},
			},
			expectedPort: 20002,
			expectError:  false,
		},
		{
			name: "non-TCP listener is rejected",
			subsystem: spdktypes.NvmfSubsystem{
				ListenAddresses: []spdktypes.NvmfSubsystemListenAddress{{
					Trtype:  spdktypes.NvmeTransportTypeRDMA,
					Adrfam:  spdktypes.NvmeAddressFamilyIPv4,
					Trsvcid: "20003",
				}},
			},
			expectedPort: 0,
			expectError:  true,
		},
		{
			name: "empty listeners returns error",
			subsystem: spdktypes.NvmfSubsystem{
				ListenAddresses: nil,
			},
			expectedPort: 0,
			expectError:  true,
		},
	}
	for _, tc := range testCases {
		c.Logf("testing getExposedPort.%s", tc.name)
		port, err := getExposedPort(&tc.subsystem)
		if tc.expectError {
			c.Assert(err, NotNil, Commentf("Test case '%s': expected error", tc.name))
		} else {
			c.Assert(err, IsNil, Commentf("Test case '%s': unexpected error", tc.name))
			c.Assert(port, Equals, tc.expectedPort,
				Commentf("Test case '%s': unexpected port", tc.name))
		}
	}
}

func (s *TestSuite) TestValidateAndUpdateReplicaBdevLocalLvol(c *C) {
	const (
		backendName = "sg-0"
		headAlias   = "lvs/head"
		specSize    = 4096
	)

	newLvolBdev := func() *spdktypes.BdevInfo {
		return &spdktypes.BdevInfo{
			BdevInfoBasic: spdktypes.BdevInfoBasic{
				Name:        "uuid-head",
				Aliases:     []string{headAlias},
				ProductName: spdktypes.BdevProductNameLvol,
				BlockSize:   512,
				NumBlocks:   specSize / 512,
			},
			DriverSpecific: &spdktypes.BdevDriverSpecific{Lvol: &spdktypes.BdevDriverSpecificLvol{}},
		}
	}

	cases := []struct {
		name                      string
		localBdevName             string
		resizedBeforeEngineExpand bool
		bdev                      *spdktypes.BdevInfo
		wantMode                  lhtypes.Mode
		wantErrSubstr             string // "" => no error
	}{
		{"local lvol accepted", headAlias, false, newLvolBdev(), lhtypes.ModeRW, ""},
		{"local lvol matched by name", headAlias, false, func() *spdktypes.BdevInfo {
			b := newLvolBdev()
			b.Name, b.Aliases = headAlias, nil
			return b
		}(), lhtypes.ModeRW, ""},
		{"nil bdev", headAlias, false, nil, lhtypes.ModeERR, "cannot find a bdev"},
		{"size mismatch", headAlias, false, func() *spdktypes.BdevInfo {
			b := newLvolBdev()
			b.NumBlocks = 4
			return b
		}(), lhtypes.ModeERR, "mismatching"},
		{"not an lvol", headAlias, false, func() *spdktypes.BdevInfo {
			b := newLvolBdev()
			b.ProductName = spdktypes.BdevProductNameNvme
			b.DriverSpecific = &spdktypes.BdevDriverSpecific{Nvme: &spdktypes.BdevDriverSpecificNvme{}}
			return b
		}(), lhtypes.ModeERR, "bdev type"},
		{"alias mismatch", headAlias, false, func() *spdktypes.BdevInfo {
			b := newLvolBdev()
			b.Aliases = []string{"lvs/other"}
			return b
		}(), lhtypes.ModeERR, "expected local base bdev"},
		// ShardGroupExpand grows the head lvol before EngineExpand is called,
		// and SPDK reports the new lvol size before the raid bdev has grown.
		{"local lvol grew before the raid, backend resized before EngineExpand", headAlias, true, func() *spdktypes.BdevInfo {
			b := newLvolBdev()
			b.NumBlocks = 2 * specSize / 512
			return b
		}(), lhtypes.ModeRW, ""},
		// The engine resizes a replica itself, so a larger lvol is a mismatch.
		{"local lvol grew before the raid, backend resized by the engine", headAlias, false, func() *spdktypes.BdevInfo {
			b := newLvolBdev()
			b.NumBlocks = 2 * specSize / 512
			return b
		}(), lhtypes.ModeERR, "mismatching"},
		{"local lvol smaller than the engine, backend resized before EngineExpand", headAlias, true, func() *spdktypes.BdevInfo {
			b := newLvolBdev()
			b.NumBlocks = 4
			return b
		}(), lhtypes.ModeERR, "mismatching"},
		// An NVMe-oF backend must still take the NVMe checks even when the
		// bdev happens to be an lvol.
		{"NVMe-oF backend keeps NVMe checks", "", false, newLvolBdev(), lhtypes.ModeERR, "bdev type"},
	}

	for _, tc := range cases {
		c.Logf("testing validateAndUpdateReplicaBdev.%s", tc.name)

		e := NewEngine("engine-a", "vol-a", lhtypes.FrontendSPDKTCPBlockdev, commonnet.IPFamilyUnspecified, specSize, make(chan interface{}, 1), defaultTestSnapshotMaxCount, nil)
		u := newFakeBackend(backendName, "10.0.0.1:20001")
		u.localBdevName = tc.localBdevName
		u.resizedBeforeEngineExpand = tc.resizedBeforeEngineExpand
		u.SetMode(lhtypes.ModeRW)
		e.backends[backendName] = u

		mode, err := e.validateAndUpdateReplicaBdev(backendName, tc.bdev)

		c.Assert(mode, Equals, tc.wantMode, Commentf("case=%s", tc.name))
		if tc.wantErrSubstr == "" {
			c.Assert(err, IsNil, Commentf("case=%s", tc.name))
		} else {
			c.Assert(err, NotNil, Commentf("case=%s", tc.name))
			c.Assert(strings.Contains(err.Error(), tc.wantErrSubstr), Equals, true, Commentf("case=%s err=%v", tc.name, err))
		}
	}
}

func (s *TestSuite) TestValidateAndMaybeAdjustSpecSize(c *C) {
	const (
		blockSize   = 512
		backendName = "backend-0"
		backendAddr = "10.0.0.1:20001"
		growErr     = "smaller than actual raid bdev size"
	)

	cases := []struct {
		name          string
		specSize      uint64
		raidSize      uint64
		backend       Backend // nil => the engine has no backend
		wantSpecSize  uint64
		wantUpdate    bool
		wantErrSubstr string // "" => no error
	}{
		{"sizes match", 4096, 4096, newReplicaBackend(backendName, backendAddr, nil), 4096, false, ""},
		{"raid is smaller, spec size follows", 8192, 4096, newReplicaBackend(backendName, backendAddr, nil), 4096, false, ""},
		// ShardGroupExpand grew the backend before EngineExpand was called.
		{"raid grew, shardgroup backend", 4096, 8192, newShardGroupBackend(backendName, backendAddr, "", nil), 8192, true, ""},
		// The engine resizes replicas itself, so this must not happen.
		{"raid grew, replica backend", 4096, 8192, newReplicaBackend(backendName, backendAddr, nil), 4096, false, growErr},
		{"raid grew, no backend", 4096, 8192, nil, 4096, false, growErr},
	}

	for _, tc := range cases {
		c.Logf("testing validateAndMaybeAdjustSpecSizeNoLock.%s", tc.name)

		e := NewEngine("engine-a", "vol-a", lhtypes.FrontendSPDKTCPBlockdev, commonnet.IPFamilyUnspecified, tc.specSize, make(chan interface{}, 1), defaultTestSnapshotMaxCount, nil)
		if tc.backend != nil {
			e.backends[backendName] = tc.backend
		}

		updateRequired := false
		err := e.validateAndMaybeAdjustSpecSizeNoLock(&spdktypes.BdevInfo{
			BdevInfoBasic: spdktypes.BdevInfoBasic{BlockSize: blockSize, NumBlocks: tc.raidSize / blockSize},
		}, &updateRequired)

		if tc.wantErrSubstr == "" {
			c.Assert(err, IsNil, Commentf("case=%s", tc.name))
		} else {
			c.Assert(err, NotNil, Commentf("case=%s", tc.name))
			c.Assert(strings.Contains(err.Error(), tc.wantErrSubstr), Equals, true, Commentf("case=%s err=%v", tc.name, err))
		}
		c.Assert(e.SpecSize, Equals, tc.wantSpecSize, Commentf("case=%s", tc.name))
		c.Assert(updateRequired, Equals, tc.wantUpdate, Commentf("case=%s", tc.name))
	}
}

//	. "gopkg.in/check.v1"

// func (s *TestSuite) xxTestcheckInitiatorAndTargetCreationRequirementsForNvmeTcpFrontend(c *C) {
// 	testCases := []struct {
// 		name                              string
// 		podIP                             string
// 		initiatorIP                       string
// 		targetIP                          string
// 		port                              int32
// 		targetPort                        int32
// 		standbyTargetPort                 int32
// 		expectedInitiatorCreationRequired bool
// 		expectedTargetCreationRequired    bool
// 		expectedError                     error
// 	}{
// 		{
// 			name:                              "Create both initiator and target instances",
// 			podIP:                             "192.168.1.1",
// 			initiatorIP:                       "192.168.1.1",
// 			targetIP:                          "192.168.1.1",
// 			port:                              0,
// 			targetPort:                        0,
// 			standbyTargetPort:                 0,
// 			expectedInitiatorCreationRequired: true,
// 			expectedTargetCreationRequired:    true,
// 			expectedError:                     nil,
// 		},
// 		{
// 			name:                              "Create local target instance on the node with initiator instance",
// 			podIP:                             "192.168.1.1",
// 			initiatorIP:                       "192.168.1.1",
// 			targetIP:                          "192.168.1.1",
// 			port:                              8080,
// 			targetPort:                        0,
// 			standbyTargetPort:                 0,
// 			expectedInitiatorCreationRequired: false,
// 			expectedTargetCreationRequired:    true,
// 			expectedError:                     nil,
// 		},
// 		{
// 			name:                              "Create local initiator instance only",
// 			podIP:                             "192.168.1.1",
// 			initiatorIP:                       "192.168.1.1",
// 			targetIP:                          "192.168.1.2",
// 			port:                              0,
// 			targetPort:                        0,
// 			standbyTargetPort:                 0,
// 			expectedInitiatorCreationRequired: true,
// 			expectedTargetCreationRequired:    false,
// 			expectedError:                     nil,
// 		},
// 		{
// 			name:                              "Create local target instance on the node without initiator instance",
// 			podIP:                             "192.168.1.2",
// 			initiatorIP:                       "192.168.1.1",
// 			targetIP:                          "192.168.1.2",
// 			port:                              0,
// 			targetPort:                        0,
// 			standbyTargetPort:                 0,
// 			expectedInitiatorCreationRequired: false,
// 			expectedTargetCreationRequired:    true,
// 			expectedError:                     nil,
// 		},
// 		{
// 			name:                              "Invalid initiator and target addresses",
// 			podIP:                             "192.168.1.1",
// 			initiatorIP:                       "192.168.1.2",
// 			targetIP:                          "192.168.1.3",
// 			port:                              0,
// 			targetPort:                        0,
// 			standbyTargetPort:                 0,
// 			expectedInitiatorCreationRequired: false,
// 			expectedTargetCreationRequired:    false,
// 			expectedError:                     fmt.Errorf("invalid initiator and target addresses for engine test-engine creation with initiator address 192.168.1.2 and target address 192.168.1.3"),
// 		},
// 		{
// 			name:                              "Standby target instance is already created",
// 			podIP:                             "192.168.1.1",
// 			initiatorIP:                       "192.168.1.1",
// 			targetIP:                          "192.168.1.1",
// 			port:                              100,
// 			targetPort:                        0,
// 			standbyTargetPort:                 105,
// 			expectedInitiatorCreationRequired: false,
// 			expectedTargetCreationRequired:    false,
// 			expectedError:                     nil,
// 		},
// 	}
// 	for testName, testCase := range testCases {
// 		c.Logf("testing checkInitiatorAndTargetCreationRequirementsForNvmeTcpFrontend.%v", testName)

// 		engine := &Engine{
// 			NvmeTcpFrontend: &NvmeTcpFrontend{
// 				Port:              testCase.port,
// 				TargetPort:        testCase.targetPort,
// 				StandbyTargetPort: testCase.standbyTargetPort,
// 			},

// 			Name: "test-engine",
// 			log:  safelog.NewSafeLogger(logrus.NewEntry(logrus.New())),
// 		}

// 		initiatorCreationRequired, targetCreationRequired, err := engine.checkInitiatorAndTargetCreationRequirements(testCase.podIP, testCase.initiatorIP, testCase.targetIP)

// 		c.Assert(initiatorCreationRequired, Equals, testCase.expectedInitiatorCreationRequired,
// 			Commentf("Test case '%s': unexpected initiator creation requirement", testCase.name))
// 		c.Assert(targetCreationRequired, Equals, testCase.expectedTargetCreationRequired,
// 			Commentf("Test case '%s': unexpected target creation requirement", testCase.name))
// 		c.Assert(err, DeepEquals, testCase.expectedError,
// 			Commentf("Test case '%s': unexpected error result", testCase.name))
// 	}
// }

// func (s *TestSuite) xxTestIsNewEngine(c *C) {
// 	testCases := []struct {
// 		name     string
// 		engine   *Engine
// 		expected bool
// 	}{
// 		{
// 			name:   "New engine with empty IP and TargetIP and StandbyTargetPort 0",
// 			engine: &Engine{
// 				// NvmeTcpFrontend: &NvmeTcpFrontend{
// 				// 	IP:                "",
// 				// 	TargetIP:          "",
// 				// 	StandbyTargetPort: 0,
// 				// },
// 			},
// 			expected: true,
// 		},
// 		{
// 			name:   "Engine with non-empty IP",
// 			engine: &Engine{
// 				// NvmeTcpFrontend: &NvmeTcpFrontend{
// 				// 	IP:                "192.168.1.1",
// 				// 	TargetIP:          "",
// 				// 	StandbyTargetPort: 0,
// 				// },
// 			},
// 			expected: false,
// 		},
// 		{
// 			name:   "Engine with non-empty TargetIP",
// 			engine: &Engine{
// 				// NvmeTcpFrontend: &NvmeTcpFrontend{
// 				// 	IP:                "",
// 				// 	TargetIP:          "192.168.1.2",
// 				// 	StandbyTargetPort: 0,
// 				// },
// 			},
// 			expected: false,
// 		},
// 		{
// 			name:   "Engine with non-zero StandbyTargetPort",
// 			engine: &Engine{
// 				// NvmeTcpFrontend: &NvmeTcpFrontend{
// 				// 	IP:                "",
// 				// 	TargetIP:          "",
// 				// 	StandbyTargetPort: 8080,
// 				// },
// 			},
// 			expected: false,
// 		},
// 	}

// 	for testName, testCase := range testCases {
// 		c.Logf("testing isNewEngine.%v", testName)
// 		result := testCase.engine.isNewNvmeTcpFrontendEngine()
// 		c.Assert(result, Equals, testCase.expected, Commentf("Test case '%s': unexpected result", testCase.name))
// 	}
// }

// func (s *TestSuite) xxTestReleaseTargetAndStandbyTargetPorts(c *C) {
// 	testCases := []struct {
// 		name                      string
// 		engine                    *Engine
// 		expectedTargetPort        int32
// 		expectedStandbyTargetPort int32
// 		expectedError             error
// 	}{
// 		{
// 			name: "Release both target and standby target ports",
// 			engine: &Engine{
// 				NvmeTcpFrontend: &NvmeTcpFrontend{
// 					TargetPort:        2000,
// 					StandbyTargetPort: 2005,
// 				},
// 			},
// 			expectedTargetPort:        0,
// 			expectedStandbyTargetPort: 0,
// 			expectedError:             nil,
// 		},
// 		{
// 			name: "Release target port only but standby target port is not set",
// 			engine: &Engine{
// 				NvmeTcpFrontend: &NvmeTcpFrontend{
// 					TargetPort:        2000,
// 					StandbyTargetPort: 0,
// 				},
// 			},
// 			expectedTargetPort:        0,
// 			expectedStandbyTargetPort: 0,
// 			expectedError:             nil,
// 		},
// 		{
// 			name: "Release target and standby ports when they are the same",
// 			engine: &Engine{
// 				NvmeTcpFrontend: &NvmeTcpFrontend{
// 					TargetPort:        2000,
// 					StandbyTargetPort: 2000,
// 				},
// 			},
// 			expectedTargetPort:        0,
// 			expectedStandbyTargetPort: 0,
// 			expectedError:             nil,
// 		},
// 		{
// 			name: "Release snapshot target port only",
// 			engine: &Engine{
// 				NvmeTcpFrontend: &NvmeTcpFrontend{
// 					TargetPort:        0,
// 					StandbyTargetPort: 2000,
// 				},
// 			},
// 			expectedTargetPort:        0,
// 			expectedStandbyTargetPort: 0,
// 			expectedError:             nil,
// 		},
// 	}

// 	for testName, testCase := range testCases {
// 		c.Logf("testing releaseTargetAndStandbyTargetPorts.%v", testName)

// 		bitmap, err := commonbitmap.NewBitmap(0, 100000)
// 		c.Assert(err, IsNil)

// 		err = testCase.engine.releaseTargetAndStandbyTargetPorts(bitmap)
// 		c.Assert(err, DeepEquals, testCase.expectedError, Commentf("Test case '%s': unexpected error result", testCase.name))
// 		c.Assert(testCase.engine.NvmeTcpFrontend.TargetPort, Equals, testCase.expectedTargetPort, Commentf("Test case '%s': unexpected target port", testCase.name))
// 		// c.Assert(testCase.engine.NvmeTcpFrontend.StandbyTargetPort, Equals, testCase.expectedStandbyTargetPort, Commentf("Test case '%s': unexpected standby target port", testCase.name))
// 	}
// }
