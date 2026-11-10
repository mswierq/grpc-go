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
	"io"
	"net"
	"os"
	"strings"
	"syscall"
	"time"
	"unsafe"

	"golang.org/x/sys/unix"
	"google.golang.org/grpc/grpclog"
)

var logger = grpclog.Component("transport")

// tracedBufferTimeout is the maximum time a sampled write waits for its
// timestamps before being discarded. It bounds the memory used by writes
// whose timestamps are never received.
var tracedBufferTimeout = time.Minute

// maxPendingTracedBuffers is the maximum number of sampled writes waiting for
// timestamps. Writes are not sampled while this limit is reached, which bounds
// memory usage if timestamps are delayed or lost.
const maxPendingTracedBuffers = 16

// timestampingFlags are the SO_TIMESTAMPING flags set on sockets for which
// per-write latency metrics are enabled, as specified in gRFC A80. They do not
// request timestamps for any write by themselves: timestamps are requested per
// sendmsg call using a control message.
const timestampingFlags = unix.SOF_TIMESTAMPING_SOFTWARE |
	unix.SOF_TIMESTAMPING_OPT_ID |
	unix.SOF_TIMESTAMPING_OPT_TSONLY |
	unix.SOF_TIMESTAMPING_OPT_ID_TCP |
	unix.SOF_TIMESTAMPING_OPT_STATS

// errQueueOOBSize is the size of the buffer receiving control messages from
// the error queue. Each message carries a scm_timestamping, the TCP stats
// requested by SOF_TIMESTAMPING_OPT_STATS and a sock_extended_err.
const errQueueOOBSize = 2048

// Control messages requesting timestamps for a sendmsg call. They are only
// read after initialization.
var (
	// cmsgSchedSndAck requests all timestamps for a write sampled in a
	// single chunk.
	cmsgSchedSndAck = timestampingCmsg(unix.SOF_TIMESTAMPING_TX_SCHED | unix.SOF_TIMESTAMPING_TX_SOFTWARE | unix.SOF_TIMESTAMPING_TX_ACK)
	// cmsgSchedSnd requests the timestamps of the first chunk of a write
	// sampled in two chunks.
	cmsgSchedSnd = timestampingCmsg(unix.SOF_TIMESTAMPING_TX_SCHED | unix.SOF_TIMESTAMPING_TX_SOFTWARE)
	// cmsgAck requests the timestamp of the second chunk of a write sampled
	// in two chunks.
	cmsgAck = timestampingCmsg(unix.SOF_TIMESTAMPING_TX_ACK)
)

// timestampingCmsg returns a SOL_SOCKET/SO_TIMESTAMPING control message with
// the given flags.
func timestampingCmsg(flags uint32) []byte {
	b := make([]byte, syscall.CmsgSpace(4))
	h := (*syscall.Cmsghdr)(unsafe.Pointer(&b[0]))
	h.Level = syscall.SOL_SOCKET
	h.Type = unix.SO_TIMESTAMPING
	h.SetLen(syscall.CmsgLen(4))
	binary.NativeEndian.PutUint32(b[syscall.CmsgLen(0):], flags)
	return b
}

// enableTimestamping sets the SO_TIMESTAMPING socket option needed for
// per-write latency metrics.
func enableTimestamping(rawConn syscall.RawConn) error {
	var sockErr error
	if err := rawConn.Control(func(fd uintptr) {
		sockErr = unix.SetsockoptInt(int(fd), unix.SOL_SOCKET, unix.SO_TIMESTAMPING, timestampingFlags)
	}); err != nil {
		return err
	}
	if sockErr != nil {
		return os.NewSyscallError("setsockopt", sockErr)
	}
	return nil
}

// tracedBuffer is a write sampled for per-write latency metrics, waiting for
// its timestamps.
type tracedBuffer struct {
	// schedSndSeqNo is the ID of the timestamps used for sender latency, i.e.
	// the sequence number of the last byte of the chunk sent with
	// SOF_TIMESTAMPING_TX_SCHED and SOF_TIMESTAMPING_TX_SOFTWARE.
	schedSndSeqNo uint32
	// ackSeqNo is the ID of the ACK timestamp, i.e. the sequence number of
	// the last byte of the chunk sent with SOF_TIMESTAMPING_TX_ACK.
	ackSeqNo uint32
	// transferSizeLabel is the value of the grpc.transfer_size label.
	transferSizeLabel string
	// createdAt is when the write was sampled.
	createdAt time.Time

	// Timestamps received so far. Zero if not received yet.
	schedTime time.Time
	sndTime   time.Time
	ackTime   time.Time
	// senderLatencyRecorded is true once sender latency has been recorded.
	senderLatencyRecorded bool
}

// seqGTE reports whether sequence number a is after or equal to b, taking
// wraparound into account.
func seqGTE(a, b uint32) bool {
	return int32(a-b) >= 0
}

// sampledWriteLocked writes b, requesting timestamps for its first bytes as
// specified in gRFC A80. c.writeMu must be held.
func (c *Conn) sampledWriteLocked(b []byte) (int, error) {
	benchmarkSize, label := transferSizeBucket(len(b))
	// Writes whose benchmark size exceeds 1KiB are sent in two chunks: the
	// first 1KiB requests the SCHED and SND timestamps and the rest of the
	// benchmark requests the ACK timestamp. Smaller ones are sent in a single
	// chunk requesting all the timestamps.
	const firstChunkSize = 1024
	singleChunk := benchmarkSize <= firstChunkSize
	ackSeqNo := c.seqNo + uint32(benchmarkSize) - 1
	schedSndSeqNo := ackSeqNo
	if !singleChunk {
		schedSndSeqNo = c.seqNo + firstChunkSize - 1
	}
	// The traced buffer is registered before writing, as the timestamps could
	// otherwise be read by a concurrent drain of the error queue before the
	// traced buffer exists, and be dropped.
	tb := c.addTracedBuffer(schedSndSeqNo, ackSeqNo, label)

	var total int
	if singleChunk {
		n, err := c.sendChunkLocked(b[:benchmarkSize], cmsgSchedSndAck)
		total += n
		if err != nil {
			c.removeTracedBuffer(tb)
			return total, err
		}
	} else {
		n, err := c.sendChunkLocked(b[:firstChunkSize], cmsgSchedSnd)
		total += n
		if err != nil {
			c.removeTracedBuffer(tb)
			return total, err
		}
		n, err = c.sendChunkLocked(b[firstChunkSize:benchmarkSize], cmsgAck)
		total += n
		if err != nil {
			c.removeTracedBuffer(tb)
			return total, err
		}
	}
	return c.writeTailLocked(b, total)
}

// sendChunkLocked writes chunk with the control message oob and records op
// metrics for it. c.writeMu must be held.
func (c *Conn) sendChunkLocked(chunk, oob []byte) (int, error) {
	n, err := c.sendmsg(chunk, oob)
	if n > 0 {
		c.recordWrite(len(chunk))
		c.seqNo += uint32(n)
	}
	return n, err
}

// writeTailLocked writes b[written:], if not empty, and returns the total
// number of bytes of b written. c.writeMu must be held.
func (c *Conn) writeTailLocked(b []byte, written int) (int, error) {
	if written >= len(b) {
		return written, nil
	}
	n, err := c.write(b[written:])
	c.seqNo += uint32(n)
	return written + n, err
}

// sendmsg writes all of b, attaching the control message oob to every sendmsg
// call, and waits for the socket to be writable when needed. It returns the
// number of bytes written, which is less than len(b) only if an error is
// returned.
//
// The control message is attached, along with MSG_EOR, to the sendmsg call
// writing the last byte of b, so that the kernel requests the timestamps for
// that byte and does not append later writes to the timestamped skb. The
// first call tries to write all of b at once. If it writes only part of b,
// the rest except the last byte is written without control message, and the
// last byte is written on its own with the control message. At most one
// timestamp is thus requested for an earlier byte, which does not match the
// sequence numbers of the traced buffer and is ignored.
//
// The syscall package is used rather than the unix package for consistency
// with *net.TCPConn, to avoid false positives of the race detector.
func (c *Conn) sendmsg(b, oob []byte) (int, error) {
	var written int
	var partial bool
	var opErr error
	err := c.rawConn.Write(func(fd uintptr) bool {
		for written < len(b) {
			p, o, flags := b[written:], oob, syscall.MSG_EOR
			if partial && len(p) > 1 {
				p, o, flags = p[:len(p)-1], nil, 0
			}
			n, err := syscall.SendmsgN(int(fd), p, o, nil, flags)
			switch {
			case err == syscall.EINTR:
				continue
			case err == syscall.EAGAIN:
				// Read the timestamps waiting in the error queue, which
				// would otherwise keep EPOLLERR reported for the socket
				// while waiting for it to be writable.
				c.drainErrQueueFD(fd)
				// Wait for the socket to be writable.
				return false
			case err != nil:
				opErr = os.NewSyscallError("sendmsg", err)
				return true
			case n == 0:
				opErr = io.ErrShortWrite
				return true
			}
			written += n
			partial = true
		}
		return true
	})
	if err == nil {
		err = opErr
	}
	if err != nil {
		return written, &net.OpError{Op: "write", Net: "tcp", Source: c.LocalAddr(), Addr: c.RemoteAddr(), Err: err}
	}
	return written, nil
}

// addTracedBuffer registers a sampled write waiting for its timestamps. It
// returns nil if the connection is closed.
func (c *Conn) addTracedBuffer(schedSndSeqNo, ackSeqNo uint32, transferSizeLabel string) *tracedBuffer {
	c.errQueueMu.Lock()
	defer c.errQueueMu.Unlock()
	if c.errQueueClosed {
		return nil
	}
	tb := &tracedBuffer{
		schedSndSeqNo:     schedSndSeqNo,
		ackSeqNo:          ackSeqNo,
		transferSizeLabel: transferSizeLabel,
		createdAt:         time.Now(),
	}
	c.tracedBuffers = append(c.tracedBuffers, tb)
	c.numTracedBuffers.Store(int32(len(c.tracedBuffers)))
	return tb
}

// removeTracedBuffer unregisters tb, if still registered.
func (c *Conn) removeTracedBuffer(tb *tracedBuffer) {
	if tb == nil {
		return
	}
	c.errQueueMu.Lock()
	defer c.errQueueMu.Unlock()
	remaining := c.tracedBuffers[:0]
	for _, t := range c.tracedBuffers {
		if t != tb {
			remaining = append(remaining, t)
		}
	}
	clear(c.tracedBuffers[len(remaining):])
	c.tracedBuffers = remaining
	c.numTracedBuffers.Store(int32(len(c.tracedBuffers)))
}

// maybeDrainErrQueue drains the error queue if sampled writes are waiting for
// timestamps.
func (c *Conn) maybeDrainErrQueue() {
	if c.numTracedBuffers.Load() > 0 {
		c.drainErrQueue()
	}
}

// drainErrQueue reads all the timestamps available in the error queue without
// blocking and records the per-write latency metrics they complete.
func (c *Conn) drainErrQueue() {
	c.errQueueMu.Lock()
	defer c.errQueueMu.Unlock()
	if c.errQueueClosed {
		return
	}
	c.drainErrQueueLocked()
}

// closeErrQueue drains the error queue one last time and discards the sampled
// writes still waiting for timestamps. It must be called before the socket is
// closed.
func (c *Conn) closeErrQueue() {
	c.errQueueMu.Lock()
	defer c.errQueueMu.Unlock()
	if len(c.tracedBuffers) > 0 {
		c.drainErrQueueLocked()
	}
	c.errQueueClosed = true
	c.tracedBuffers = nil
	c.numTracedBuffers.Store(0)
}

// drainErrQueueLocked reads all the timestamps available in the error queue
// without blocking, processes them and evicts stale traced buffers.
// c.errQueueMu must be held.
func (c *Conn) drainErrQueueLocked() {
	// Control only fails if the connection is closed, in which case there is
	// nothing to drain.
	c.rawConn.Control(c.drainErrQueueFDLocked)
}

// drainErrQueueFD is like drainErrQueue, for use when the socket descriptor fd
// is already available, i.e. from a syscall.RawConn callback.
func (c *Conn) drainErrQueueFD(fd uintptr) {
	c.errQueueMu.Lock()
	defer c.errQueueMu.Unlock()
	if c.errQueueClosed {
		return
	}
	c.drainErrQueueFDLocked(fd)
}

// drainErrQueueFDLocked reads all the timestamps available in the error queue
// of the socket fd without blocking, processes them and evicts stale traced
// buffers. c.errQueueMu must be held.
func (c *Conn) drainErrQueueFDLocked(fd uintptr) {
	if c.errQueueOOB == nil {
		c.errQueueOOB = make([]byte, errQueueOOBSize)
	}
	// With SOF_TIMESTAMPING_OPT_TSONLY, messages have no payload. Providing a
	// non-empty buffer prevents syscall.Recvmsg from querying the socket type.
	var p [1]byte
	for {
		_, oobn, _, _, err := syscall.Recvmsg(int(fd), p[:], c.errQueueOOB, syscall.MSG_ERRQUEUE|syscall.MSG_DONTWAIT)
		if err == syscall.EINTR {
			continue
		}
		if err != nil {
			// EAGAIN means that the error queue is empty.
			break
		}
		c.processErrQueueMessageLocked(c.errQueueOOB[:oobn])
	}
	c.evictStaleTracedBuffersLocked(time.Now())
}

// Delays between retries of a read failing with a "not pollable" error. The
// delay starts at minNotPollableRetryDelay for each read and doubles after
// each retry, up to maxNotPollableRetryDelay, so that a persistent stall (e.g.
// a peer advertising a zero window while no data is received) does not cause
// frequent wakeups.
const (
	minNotPollableRetryDelay = time.Millisecond
	maxNotPollableRetryDelay = 50 * time.Millisecond
)

// notPollableRecoveryHook is called each time a read failing with a "not
// pollable" error is retried. Tests override it to verify that the recovery
// path is exercised.
var notPollableRecoveryHook = func() {}

// isNotPollable reports whether err is the error returned by the Go runtime
// poller when the last epoll event for the socket was EPOLLERR alone. The
// error (internal/poll.ErrNotPollable) is not exported, hence the string
// comparison.
func isNotPollable(err error) bool {
	return err != nil && strings.Contains(err.Error(), "not pollable")
}

// recoverFromNotPollable handles an error returned by a read. It returns true
// if the read must be retried, or false and the error to return otherwise.
// delay is the time to wait before retrying. It must be initialized to zero
// for each read, and is updated for the next retry.
//
// The kernel reports EPOLLERR for a socket whenever its error queue is not
// empty, which is the case while timestamps are waiting to be read. If the
// socket is at the same time neither readable nor writable (e.g. it waits for
// data while its send buffer is full), epoll reports EPOLLERR alone. The Go
// runtime poller then fails pending and subsequent reads with a "not pollable"
// error, until it receives an epoll event for the socket that is not EPOLLERR
// alone (e.g. EPOLLIN or EPOLLOUT).
//
// When per-write latency metrics are enabled, such an error is therefore
// transient if the socket has no pending error: the error queue is drained so
// that EPOLLERR is not reported anymore, and the read is retried after a
// delay, giving the runtime poller a chance to process a new epoll event.
// Close and read deadlines are still honored, as the runtime poller reports
// them before the "not pollable" error.
func (c *Conn) recoverFromNotPollable(err error, delay *time.Duration) (bool, error) {
	if !c.enableWriteLatencyMetrics || !isNotPollable(err) {
		return false, err
	}
	var soErr int
	var getErr error
	if cerr := c.rawConn.Control(func(fd uintptr) {
		c.drainErrQueueFD(fd)
		soErr, getErr = unix.GetsockoptInt(int(fd), unix.SOL_SOCKET, unix.SO_ERROR)
	}); cerr != nil || getErr != nil {
		return false, err
	}
	if soErr != 0 {
		return false, &net.OpError{Op: "read", Net: "tcp", Source: c.LocalAddr(), Addr: c.RemoteAddr(), Err: os.NewSyscallError("read", syscall.Errno(soErr))}
	}
	notPollableRecoveryHook()
	switch {
	case *delay < minNotPollableRetryDelay:
		*delay = minNotPollableRetryDelay
	case *delay < maxNotPollableRetryDelay:
		*delay = min(2**delay, maxNotPollableRetryDelay)
	}
	time.Sleep(*delay)
	return true, nil
}

// processErrQueueMessageLocked processes the control messages of a message
// read from the error queue. c.errQueueMu must be held.
func (c *Conn) processErrQueueMessageLocked(oob []byte) {
	msgs, err := syscall.ParseSocketControlMessage(oob)
	if err != nil {
		return
	}
	var ts time.Time
	var serr *unix.SockExtendedErr
	for _, m := range msgs {
		switch {
		case m.Header.Level == unix.SOL_SOCKET && m.Header.Type == unix.SCM_TIMESTAMPING:
			var tss unix.ScmTimestamping
			if len(m.Data) < int(unsafe.Sizeof(tss)) {
				continue
			}
			// Copy to avoid relying on the alignment of the data.
			copy(unsafe.Slice((*byte)(unsafe.Pointer(&tss)), unsafe.Sizeof(tss)), m.Data)
			// Software timestamps are reported in the first timespec.
			ts = time.Unix(tss.Ts[0].Unix())
		case m.Header.Level == unix.SOL_IP && m.Header.Type == unix.IP_RECVERR,
			m.Header.Level == unix.SOL_IPV6 && m.Header.Type == unix.IPV6_RECVERR:
			e := &unix.SockExtendedErr{}
			if len(m.Data) < int(unsafe.Sizeof(*e)) {
				continue
			}
			copy(unsafe.Slice((*byte)(unsafe.Pointer(e)), unsafe.Sizeof(*e)), m.Data)
			serr = e
		}
	}
	if ts.IsZero() || serr == nil || serr.Origin != unix.SO_EE_ORIGIN_TIMESTAMPING || serr.Errno != uint32(unix.ENOMSG) {
		return
	}
	c.processTimestampLocked(serr.Info, serr.Data, ts)
}

// processTimestampLocked processes a timestamp of type tsType (one of the
// SCM_TSTAMP_* constants) for the write ending at sequence number seqNo, and
// records the per-write latency metrics it completes. c.errQueueMu must be
// held.
func (c *Conn) processTimestampLocked(tsType, seqNo uint32, ts time.Time) {
	remaining := c.tracedBuffers[:0]
	for _, tb := range c.tracedBuffers {
		// A timestamp applies to all the bytes up to seqNo.
		switch tsType {
		case unix.SCM_TSTAMP_SCHED:
			if tb.schedTime.IsZero() && seqGTE(seqNo, tb.schedSndSeqNo) {
				tb.schedTime = ts
			}
		case unix.SCM_TSTAMP_SND:
			if tb.sndTime.IsZero() && seqGTE(seqNo, tb.schedSndSeqNo) {
				tb.sndTime = ts
			}
		case unix.SCM_TSTAMP_ACK:
			if tb.ackTime.IsZero() && seqGTE(seqNo, tb.ackSeqNo) {
				tb.ackTime = ts
			}
		}
		if !c.recordLatenciesLocked(tb) {
			remaining = append(remaining, tb)
		}
	}
	clear(c.tracedBuffers[len(remaining):])
	c.tracedBuffers = remaining
	c.numTracedBuffers.Store(int32(len(c.tracedBuffers)))
}

// recordLatenciesLocked records the per-write latency metrics that the
// timestamps received for tb allow to compute. It returns true when tb is
// complete and must be removed. c.errQueueMu must be held.
func (c *Conn) recordLatenciesLocked(tb *tracedBuffer) bool {
	if !tb.senderLatencyRecorded && !tb.schedTime.IsZero() && !tb.sndTime.IsZero() {
		tb.senderLatencyRecorded = true
		if !tb.sndTime.Before(tb.schedTime) {
			senderLatency.Record(c.recorder, tb.sndTime.Sub(tb.schedTime).Seconds(), c.labels...)
		}
	}
	if tb.ackTime.IsZero() {
		return false
	}
	// Transfer latency is measured from the transmission of the first chunk
	// to the acknowledgment of the last chunk. The SND timestamp always
	// precedes the ACK timestamp, so no other timestamp is expected.
	if !tb.sndTime.IsZero() && !tb.ackTime.Before(tb.sndTime) {
		labels := make([]string, 0, 1+len(c.labels))
		labels = append(labels, tb.transferSizeLabel)
		labels = append(labels, c.labels...)
		transferLatency.Record(c.recorder, tb.ackTime.Sub(tb.sndTime).Seconds(), labels...)
	}
	return true
}

// evictStaleTracedBuffersLocked discards the traced buffers created more than
// tracedBufferTimeout before now. c.errQueueMu must be held.
func (c *Conn) evictStaleTracedBuffersLocked(now time.Time) {
	remaining := c.tracedBuffers[:0]
	for _, tb := range c.tracedBuffers {
		if now.Sub(tb.createdAt) <= tracedBufferTimeout {
			remaining = append(remaining, tb)
		}
	}
	clear(c.tracedBuffers[len(remaining):])
	c.tracedBuffers = remaining
	c.numTracedBuffers.Store(int32(len(c.tracedBuffers)))
}
