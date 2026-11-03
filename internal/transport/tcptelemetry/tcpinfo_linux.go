/*
 *
 * Copyright 2026 gRPC authors.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 *
 */

package tcptelemetry

import (
	"encoding/binary"
	"fmt"
	"unsafe"

	"golang.org/x/sys/unix"
)

// tcpInfoLayout is only used to compute field offsets in unix.TCPInfo.
var tcpInfoLayout unix.TCPInfo

// minTCPInfoLen is the minimum length of the struct tcp_info returned by the
// kernel for it to contain all the fields used by collectTCPInfo (the last one
// being tcpi_dsack_dups, added along with tcpi_bytes_sent and
// tcpi_bytes_retrans in Linux 4.19).
const minTCPInfoLen = unsafe.Offsetof(tcpInfoLayout.Dsack_dups) + unsafe.Sizeof(tcpInfoLayout.Dsack_dups)

// appLimitedByteOffset is the offset of the byte in struct tcp_info that holds
// the tcpi_delivery_rate_app_limited bitfield. It follows the tcpi_snd_wscale
// and tcpi_rcv_wscale bitfields (byte 6) and is not exposed by unix.TCPInfo,
// which represents bytes 6 and 7 as padding.
const appLimitedByteOffset = 7

// appLimitedMask is the mask of tcpi_delivery_rate_app_limited, the first
// (1-bit wide) bitfield of the byte at appLimitedByteOffset. C compilers
// allocate bitfields starting from the least significant bit on little-endian
// architectures and from the most significant bit on big-endian ones.
var appLimitedMask = func() byte {
	if binary.NativeEndian.Uint16([]byte{1, 0}) == 1 {
		return 0x01 // Little-endian.
	}
	return 0x80 // Big-endian.
}()

// tcpInfo is a snapshot of the TCP_INFO socket option of a connection.
type tcpInfo struct {
	unix.TCPInfo
	// deliveryRateAppLimited is the value of tcpi_delivery_rate_app_limited,
	// i.e. whether Delivery_rate was measured while the sender was
	// application-limited.
	deliveryRateAppLimited bool
}

// getTCPInfo queries the TCP_INFO socket option of the socket fd. It returns
// an error if the call fails or if the kernel returns a struct tcp_info that
// is too short to contain all the fields used by the caller.
func getTCPInfo(fd uintptr) (*tcpInfo, error) {
	info := &tcpInfo{}
	optlen := uint32(unix.SizeofTCPInfo)
	// unix.GetsockoptTCPInfo neither reports the length returned by the kernel
	// nor exposes tcpi_delivery_rate_app_limited, so getsockopt is called
	// directly.
	_, _, errno := unix.Syscall6(unix.SYS_GETSOCKOPT, fd, unix.SOL_TCP, unix.TCP_INFO, uintptr(unsafe.Pointer(&info.TCPInfo)), uintptr(unsafe.Pointer(&optlen)), 0)
	if errno != 0 {
		return nil, errno
	}
	if uintptr(optlen) < minTCPInfoLen {
		return nil, fmt.Errorf("tcptelemetry: TCP_INFO returned %d bytes, want at least %d", optlen, minTCPInfoLen)
	}
	raw := (*[unix.SizeofTCPInfo]byte)(unsafe.Pointer(&info.TCPInfo))
	info.deliveryRateAppLimited = raw[appLimitedByteOffset]&appLimitedMask != 0
	return info, nil
}
