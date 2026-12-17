package spdk

import (
	. "gopkg.in/check.v1"
)

func (s *TestSuite) TestGetNvmfEndpoint(c *C) {
	nqn := "nqn.2023-01.io.longhorn.spdk:vol-e-0"
	testCases := map[string]struct {
		ip   string
		port int32
		want string
	}{
		"IPv4 address": {
			ip:   "10.42.0.12",
			port: 20001,
			want: "nvmf://10.42.0.12:20001/nqn.2023-01.io.longhorn.spdk:vol-e-0",
		},
		"IPv6 address is in brackets": {
			ip:   "fd00:10:42::12",
			port: 20001,
			want: "nvmf://[fd00:10:42::12]:20001/nqn.2023-01.io.longhorn.spdk:vol-e-0",
		},
	}

	for name, tc := range testCases {
		c.Assert(GetNvmfEndpoint(nqn, tc.ip, tc.port), Equals, tc.want, Commentf("test case: %s", name))
	}
}
