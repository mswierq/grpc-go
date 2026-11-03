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
	"io"
	"math"
	"math/rand/v2"
	"net"
	"sync"
	"syscall"
	"time"

	estats "google.golang.org/grpc/experimental/stats"
	"google.golang.org/grpc/internal/transport/readyreader"
	"google.golang.org/grpc/mem"
)

// Conn wraps a *net.TCPConn and records the TCP telemetry metrics defined in
// gRFC A80 for it.
//
// Conn implements syscall.Conn and readyreader.Reader so that wrapping a
// connection does not disable optimizations relying on those interfaces.
type Conn struct {
	*net.TCPConn

	rawConn  syscall.RawConn
	reader   readyreader.Reader
	recorder estats.MetricsRecorder
	// labels are the values of optionalLabels for this connection.
	labels []string
	// interval is the nominal period of per-connection metrics collection.
	interval time.Duration

	closeOnce sync.Once
	// Each flag is true if at least one metric of the corresponding category
	// is enabled. Work needed only for disabled categories is skipped.
	enableConnMetrics         bool
	enableOpMetrics           bool
	enableWriteLatencyMetrics bool

	// tcpInfoMu guards the fields below. It serializes TCP_INFO collections
	// from the periodic timer and from Close.
	tcpInfoMu sync.Mutex
	// timer triggers the periodic collection of per-connection metrics.
	timer *time.Timer
	// prev holds the TCP_INFO counters of the previous collection.
	prev tcpInfoCounters
	// closed is set when the connection is closed.
	closed bool
}

// tcpInfoCounters holds the values of the cumulative TCP_INFO counters at the
// time of the previous collection, used to record deltas.
type tcpInfoCounters struct {
	bytesSent    uint64
	bytesRetrans uint64
	dataSegsOut  uint32
	totalRetrans uint32
	dsackDups    uint32
}

// WrapConn returns a net.Conn that records the TCP telemetry metrics enabled
// in recorder for conn. conn is returned unchanged if recorder is nil, if conn
// is not a *net.TCPConn, or if no TCP telemetry metric is enabled.
func WrapConn(conn net.Conn, recorder estats.MetricsRecorder) net.Conn {
	if recorder == nil {
		return conn
	}
	tcpConn, ok := conn.(*net.TCPConn)
	if !ok {
		return conn
	}
	enableConnMetrics := anyMetricEnabled(recorder,
		minRTT.Descriptor(),
		deliveryRate.Descriptor(),
		packetsSent.Descriptor(),
		packetsRetransmitted.Descriptor(),
		packetsSpuriousRetransmitted.Descriptor(),
		recurringRetransmits.Descriptor(),
		bytesSent.Descriptor(),
		bytesRetransmitted.Descriptor(),
	)
	enableOpMetrics := anyMetricEnabled(recorder,
		connectionsCreated.Descriptor(),
		connectionCount.Descriptor(),
		syscallWrites.Descriptor(),
		writeSize.Descriptor(),
		syscallReads.Descriptor(),
		readSize.Descriptor(),
	)
	enableWriteLatencyMetrics := anyMetricEnabled(recorder,
		senderLatency.Descriptor(),
		transferLatency.Descriptor(),
	)
	if !enableConnMetrics && !enableOpMetrics && !enableWriteLatencyMetrics {
		return conn
	}
	rawConn, err := tcpConn.SyscallConn()
	if err != nil {
		return conn
	}

	labels := extractAddressLabels(tcpConn.LocalAddr(), tcpConn.RemoteAddr())
	c := &Conn{
		TCPConn:                   tcpConn,
		rawConn:                   rawConn,
		reader:                    readyreader.New(tcpConn),
		recorder:                  recorder,
		labels:                    labels[:],
		interval:                  ConnectionMetricsRecordInterval,
		enableConnMetrics:         enableConnMetrics,
		enableOpMetrics:           enableOpMetrics,
		enableWriteLatencyMetrics: enableWriteLatencyMetrics,
	}
	if enableOpMetrics {
		connectionsCreated.Record(recorder, 1, c.labels...)
		connectionCount.Record(recorder, 1, c.labels...)
	}
	if enableConnMetrics {
		// The initial delay is in [0.1, 1.1) * interval so that collections
		// for connections created at the same time are spread out.
		delay := time.Duration((0.10 + rand.Float64()) * float64(c.interval))
		c.tcpInfoMu.Lock()
		c.timer = time.AfterFunc(delay, c.onTimer)
		c.tcpInfoMu.Unlock()
	}
	return c
}

// anyMetricEnabled reports whether at least one of descs is enabled in r.
func anyMetricEnabled(r estats.MetricsRecorder, descs ...*estats.MetricDescriptor) bool {
	for _, d := range descs {
		if isMetricEnabled(r, d) {
			return true
		}
	}
	return false
}

// isMetricEnabled reports whether desc is enabled in r. If r cannot report
// which metrics are enabled, desc is considered enabled if it is enabled by
// default.
func isMetricEnabled(r estats.MetricsRecorder, desc *estats.MetricDescriptor) bool {
	if e, ok := r.(interface {
		IsMetricEnabled(*estats.MetricDescriptor) bool
	}); ok {
		return e.IsMetricEnabled(desc)
	}
	return desc.Default
}

// SyscallConn implements syscall.Conn.
func (c *Conn) SyscallConn() (syscall.RawConn, error) {
	return c.TCPConn.SyscallConn()
}

// ReadOnReady implements readyreader.Reader.
//
// Each call that reads data counts as one read syscall.
func (c *Conn) ReadOnReady(bufSize int, pool mem.BufferPool) (*[]byte, int, error) {
	buf, n, err := c.reader.ReadOnReady(bufSize, pool)
	if n > 0 {
		c.recordRead(n)
	}
	return buf, n, err
}

// Read implements net.Conn.
//
// Each call that reads data counts as one read syscall, i.e. read syscalls are
// counted at the net.Conn boundary.
func (c *Conn) Read(b []byte) (int, error) {
	n, err := c.TCPConn.Read(b)
	if n > 0 {
		c.recordRead(n)
	}
	return n, err
}

// Write implements net.Conn.
//
// Each call that writes data counts as one write syscall, i.e. write syscalls
// are counted at the net.Conn boundary, even though the underlying
// *net.TCPConn may issue several write(2) calls on partial writes.
func (c *Conn) Write(b []byte) (int, error) {
	n, err := c.TCPConn.Write(b)
	if c.enableOpMetrics && len(b) > 0 && n > 0 {
		syscallWrites.Record(c.recorder, 1, c.labels...)
		writeSize.Record(c.recorder, float64(len(b)), c.labels...)
	}
	return n, err
}

// ReadFrom implements io.ReaderFrom. It overrides the method promoted from
// *net.TCPConn so that writes go through Conn.Write and are recorded.
func (c *Conn) ReadFrom(r io.Reader) (int64, error) {
	return io.Copy(struct{ io.Writer }{c}, r)
}

// WriteTo implements io.WriterTo. It overrides the method promoted from
// *net.TCPConn so that reads go through Conn.Read and are recorded.
func (c *Conn) WriteTo(w io.Writer) (int64, error) {
	return io.Copy(w, struct{ io.Reader }{c})
}

// Close implements net.Conn. The first call records the final per-connection
// metrics before closing the underlying connection.
func (c *Conn) Close() error {
	var err error
	closed := false
	c.closeOnce.Do(func() {
		closed = true
		c.tcpInfoMu.Lock()
		c.closed = true
		if c.timer != nil {
			c.timer.Stop()
		}
		if c.enableConnMetrics {
			// This must happen before the socket is closed.
			c.collectTCPInfoLocked(true)
		}
		c.tcpInfoMu.Unlock()
		if c.enableOpMetrics {
			connectionCount.Record(c.recorder, -1, c.labels...)
		}
		err = c.TCPConn.Close()
	})
	if !closed {
		// Let the underlying connection report that it is already closed.
		return c.TCPConn.Close()
	}
	return err
}

func (c *Conn) recordRead(n int) {
	if !c.enableOpMetrics {
		return
	}
	syscallReads.Record(c.recorder, 1, c.labels...)
	readSize.Record(c.recorder, float64(n), c.labels...)
}

// onTimer collects per-connection metrics and schedules the next collection.
func (c *Conn) onTimer() {
	c.tcpInfoMu.Lock()
	defer c.tcpInfoMu.Unlock()
	if c.closed {
		return
	}
	c.collectTCPInfoLocked(false)
	// Subsequent delays are in [0.9, 1.1) * interval.
	c.timer.Reset(time.Duration((0.90 + 0.20*rand.Float64()) * float64(c.interval)))
}

// collectTCPInfoLocked queries TCP_INFO and records per-connection metrics.
// isClose must be true for the final collection performed when the connection
// is closed. c.tcpInfoMu must be held.
func (c *Conn) collectTCPInfoLocked(isClose bool) {
	var info *tcpInfo
	var infoErr error
	if err := c.rawConn.Control(func(fd uintptr) {
		info, infoErr = getTCPInfo(fd)
	}); err != nil || infoErr != nil {
		return
	}
	c.recordTCPInfoLocked(info, isClose)
}

// recordTCPInfoLocked records per-connection metrics from info. isClose must be
// true for the final collection performed when the connection is closed.
// c.tcpInfoMu must be held.
func (c *Conn) recordTCPInfoLocked(info *tcpInfo, isClose bool) {
	if info.Min_rtt > 0 && info.Min_rtt != math.MaxUint32 {
		// Min_rtt is in microseconds. The multiplication matches how the
		// histogram bounds are computed.
		minRTT.Record(c.recorder, float64(info.Min_rtt)*1e-6, c.labels...)
	}
	if !info.deliveryRateAppLimited {
		deliveryRate.Record(c.recorder, float64(info.Delivery_rate), c.labels...)
	}

	curr := tcpInfoCounters{
		dataSegsOut:  info.Data_segs_out,
		totalRetrans: info.Total_retrans,
		dsackDups:    info.Dsack_dups,
		bytesSent:    info.Bytes_sent,
		bytesRetrans: info.Bytes_retrans,
	}
	prev := c.prev
	c.prev = curr
	if curr.dataSegsOut > prev.dataSegsOut {
		packetsSent.Record(c.recorder, int64(curr.dataSegsOut-prev.dataSegsOut), c.labels...)
	}
	if curr.totalRetrans > prev.totalRetrans {
		packetsRetransmitted.Record(c.recorder, int64(curr.totalRetrans-prev.totalRetrans), c.labels...)
	}
	if curr.dsackDups > prev.dsackDups {
		packetsSpuriousRetransmitted.Record(c.recorder, int64(curr.dsackDups-prev.dsackDups), c.labels...)
	}
	if curr.bytesSent > prev.bytesSent {
		bytesSent.Record(c.recorder, int64(curr.bytesSent-prev.bytesSent), c.labels...)
	}
	if curr.bytesRetrans > prev.bytesRetrans {
		bytesRetransmitted.Record(c.recorder, int64(curr.bytesRetrans-prev.bytesRetrans), c.labels...)
	}
	if isClose && info.Retransmits > 0 {
		recurringRetransmits.Record(c.recorder, int64(info.Retransmits), c.labels...)
	}
}
