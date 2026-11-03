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
	"context"
	"io"
	"math"
	"net"
	"strconv"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/google/go-cmp/cmp"
	"github.com/google/go-cmp/cmp/cmpopts"
	estats "google.golang.org/grpc/experimental/stats"
	istats "google.golang.org/grpc/internal/stats"
	"google.golang.org/grpc/internal/testutils"
	"google.golang.org/grpc/internal/testutils/stats"
	"google.golang.org/grpc/internal/transport/readyreader"
	"google.golang.org/grpc/mem"
	gstats "google.golang.org/grpc/stats"
)

const (
	defaultTestTimeout      = 10 * time.Second
	defaultTestShortTimeout = 10 * time.Millisecond
)

// Names of the metrics in each category, used to verify category enablement.
var (
	connMetricNames = []string{
		"grpc.tcp.min_rtt",
		"grpc.tcp.delivery_rate",
		"grpc.tcp.packets_sent",
		"grpc.tcp.packets_retransmitted",
		"grpc.tcp.packets_spurious_retransmitted",
		"grpc.tcp.recurring_retransmits",
		"grpc.tcp.bytes_sent",
		"grpc.tcp.bytes_retransmitted",
	}
	opMetricNames = []string{
		"grpc.tcp.connections_created",
		"grpc.tcp.connection_count",
		"grpc.tcp.syscall_writes",
		"grpc.tcp.write_size",
		"grpc.tcp.syscall_reads",
		"grpc.tcp.read_size",
	}
	writeLatencyMetricNames = []string{
		"grpc.tcp.sender_latency",
		"grpc.tcp.transfer_latency",
	}
)

// record is a single metric recording observed by fakeRecorder.
type record struct {
	name   string
	value  float64
	labels []string
}

// fakeRecorder is a metrics recorder that stores every recording, in order.
// It implements IsMetricEnabled: all metrics are enabled if enabled is nil,
// and only the metrics in enabled otherwise. Recordings are stored regardless
// of enablement, which allows verifying that disabled metrics are not
// recorded.
//
// It also implements stats.Handler, so that it can be added to a
// MetricsRecorderList. Its stats.Handler methods are never called.
//
// Unlike stats.TestMetricsRecorder, it keeps all recordings rather than only
// the most recent one per metric type, which allows verifying sequences of
// recordings across metrics sharing the same type.
type fakeRecorder struct {
	estats.UnimplementedMetricsRecorder
	gstats.Handler

	// enabled is the set of enabled metric names, or nil if all metrics are
	// enabled. It is not modified after creation.
	enabled map[string]bool
	updated chan struct{}

	mu      sync.Mutex
	records []record
}

// newFakeRecorder returns a fakeRecorder with all metrics enabled.
func newFakeRecorder() *fakeRecorder {
	return &fakeRecorder{updated: make(chan struct{}, 1)}
}

// newFilteringRecorder returns a fakeRecorder with only the named metrics
// enabled (none if no name is provided).
func newFilteringRecorder(names ...string) *fakeRecorder {
	r := newFakeRecorder()
	r.enabled = make(map[string]bool, len(names))
	for _, n := range names {
		r.enabled[n] = true
	}
	return r
}

// IsMetricEnabled reports whether the metric described by d is enabled.
func (r *fakeRecorder) IsMetricEnabled(d *estats.MetricDescriptor) bool {
	return r.enabled == nil || r.enabled[d.Name]
}

func (r *fakeRecorder) add(name string, v float64, labels []string) {
	r.mu.Lock()
	r.records = append(r.records, record{name: name, value: v, labels: append([]string(nil), labels...)})
	r.mu.Unlock()
	select {
	case r.updated <- struct{}{}:
	default:
	}
}

func (r *fakeRecorder) RecordInt64Count(h *estats.Int64CountHandle, v int64, labels ...string) {
	r.add(h.Name, float64(v), labels)
}

func (r *fakeRecorder) RecordInt64UpDownCount(h *estats.Int64UpDownCountHandle, v int64, labels ...string) {
	r.add(h.Name, float64(v), labels)
}

func (r *fakeRecorder) RecordFloat64Histo(h *estats.Float64HistoHandle, v float64, labels ...string) {
	r.add(h.Name, v, labels)
}

// all returns a copy of all recordings.
func (r *fakeRecorder) all() []record {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]record(nil), r.records...)
}

// values returns the recorded values for the named metric, in order.
func (r *fakeRecorder) values(name string) []float64 {
	var vals []float64
	for _, rec := range r.all() {
		if rec.name == name {
			vals = append(vals, rec.value)
		}
	}
	return vals
}

// sum returns the sum of the recorded values for the named metric.
func (r *fakeRecorder) sum(name string) float64 {
	var s float64
	for _, v := range r.values(name) {
		s += v
	}
	return s
}

// waitFor blocks until cond returns true or ctx expires. cond is re-evaluated
// each time a new metric is recorded.
func (r *fakeRecorder) waitFor(ctx context.Context, cond func() bool) error {
	for {
		if cond() {
			return nil
		}
		select {
		case <-r.updated:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}

// newTCPConnPair returns a connected pair of loopback TCP connections. Both
// are closed when the test ends.
func newTCPConnPair(t *testing.T) (client, server *net.TCPConn) {
	t.Helper()
	lis, err := testutils.LocalTCPListener()
	if err != nil {
		t.Fatalf("testutils.LocalTCPListener() failed: %v", err)
	}
	defer lis.Close()

	type acceptResult struct {
		conn net.Conn
		err  error
	}
	acceptCh := make(chan acceptResult, 1)
	go func() {
		c, err := lis.Accept()
		acceptCh <- acceptResult{conn: c, err: err}
	}()
	c, err := net.Dial("tcp", lis.Addr().String())
	if err != nil {
		t.Fatalf("net.Dial(%q) failed: %v", lis.Addr(), err)
	}
	t.Cleanup(func() { c.Close() })
	res := <-acceptCh
	if res.err != nil {
		t.Fatalf("lis.Accept() failed: %v", res.err)
	}
	t.Cleanup(func() { res.conn.Close() })
	return c.(*net.TCPConn), res.conn.(*net.TCPConn)
}

// wrap calls WrapConn and registers a cleanup closing the returned conn, so
// that the periodic collection timer never outlives the test.
func wrap(t *testing.T, conn net.Conn, r estats.MetricsRecorder) net.Conn {
	t.Helper()
	c := WrapConn(conn, r)
	t.Cleanup(func() { c.Close() })
	return c
}

// addrLabels returns the expected values of the optional address labels for c.
func addrLabels(c *net.TCPConn) []string {
	local := c.LocalAddr().(*net.TCPAddr).AddrPort()
	remote := c.RemoteAddr().(*net.TCPAddr).AddrPort()
	return []string{
		local.Addr().Unmap().String(),
		strconv.Itoa(int(local.Port())),
		remote.Addr().Unmap().String(),
		strconv.Itoa(int(remote.Port())),
	}
}

// overrideInterval sets ConnectionMetricsRecordInterval for the duration of
// the test.
func overrideInterval(t *testing.T, d time.Duration) {
	t.Helper()
	orig := ConnectionMetricsRecordInterval
	ConnectionMetricsRecordInterval = d
	t.Cleanup(func() { ConnectionMetricsRecordInterval = orig })
}

// verifyLabels verifies that all recordings carry the wanted labels.
func verifyLabels(t *testing.T, recs []record, want []string) {
	t.Helper()
	for _, rec := range recs {
		if diff := cmp.Diff(want, rec.labels); diff != "" {
			t.Errorf("Labels of recording %q = %v, want %v (-want +got):\n%s", rec.name, rec.labels, want, diff)
		}
	}
}

// TestWrapConn_ReturnsConnUnwrapped verifies that WrapConn returns the
// original connection when telemetry cannot or need not be collected.
func (s) TestWrapConn_ReturnsConnUnwrapped(t *testing.T) {
	client, _ := newTCPConnPair(t)
	pipe1, pipe2 := net.Pipe()
	defer pipe1.Close()
	defer pipe2.Close()

	tests := []struct {
		name     string
		conn     net.Conn
		recorder estats.MetricsRecorder
	}{
		{
			name:     "nil_recorder",
			conn:     client,
			recorder: nil,
		},
		{
			name:     "not_tcp_conn",
			conn:     pipe1,
			recorder: newFakeRecorder(),
		},
		{
			name:     "all_metrics_disabled",
			conn:     client,
			recorder: newFilteringRecorder(),
		},
		{
			name:     "all_metrics_disabled_by_unrelated_metric",
			conn:     client,
			recorder: newFilteringRecorder("grpc.lb.pick_first.connection_attempts_succeeded"),
		},
		{
			name:     "empty_metrics_recorder_list",
			conn:     client,
			recorder: istats.NewMetricsRecorderList(nil),
		},
		{
			// TestMetricsRecorder does not implement IsMetricEnabled, so only
			// default metrics are enabled, and no TCP telemetry metric is.
			name:     "recorder_without_IsMetricEnabled",
			conn:     client,
			recorder: stats.NewTestMetricsRecorder(),
		},
		{
			name:     "metrics_recorder_list_without_IsMetricEnabled",
			conn:     client,
			recorder: istats.NewMetricsRecorderList([]gstats.Handler{stats.NewTestMetricsRecorder()}),
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			got := WrapConn(test.conn, test.recorder)
			if got != test.conn {
				got.Close()
				t.Fatalf("WrapConn() = %T(%p), want the original conn %T(%p)", got, got, test.conn, test.conn)
			}
			if fr, ok := test.recorder.(*fakeRecorder); ok {
				if recs := fr.all(); len(recs) != 0 {
					t.Errorf("WrapConn() recorded %v, want no recordings", recs)
				}
			}
		})
	}
}

// TestWrapConn_CategoryEnablement verifies that enabling a single metric
// enables exactly the category of metrics it belongs to.
func (s) TestWrapConn_CategoryEnablement(t *testing.T) {
	type flags struct {
		conn, op, writeLatency bool
	}
	tests := []struct {
		names []string
		want  flags
	}{
		{names: connMetricNames, want: flags{conn: true}},
		{names: opMetricNames, want: flags{op: true}},
		{names: writeLatencyMetricNames, want: flags{writeLatency: true}},
	}
	for _, test := range tests {
		for _, name := range test.names {
			t.Run(name, func(t *testing.T) {
				client, _ := newTCPConnPair(t)
				rec := newFilteringRecorder(name)
				c, ok := wrap(t, client, rec).(*Conn)
				if !ok {
					t.Fatalf("WrapConn() with %q enabled did not return a *Conn", name)
				}
				got := flags{conn: c.enableConnMetrics, op: c.enableOpMetrics, writeLatency: c.enableWriteLatencyMetrics}
				if got != test.want {
					t.Errorf("WrapConn() with %q enabled: got category flags %+v, want %+v", name, got, test.want)
				}
				c.tcpInfoMu.Lock()
				timerStarted := c.timer != nil
				c.tcpInfoMu.Unlock()
				if timerStarted != test.want.conn {
					t.Errorf("WrapConn() with %q enabled: periodic collection timer started = %v, want %v", name, timerStarted, test.want.conn)
				}
				gotCreated := len(rec.values("grpc.tcp.connections_created")) > 0
				if gotCreated != test.want.op {
					t.Errorf("WrapConn() with %q enabled: connections_created recorded = %v, want %v", name, gotCreated, test.want.op)
				}
				if err := c.Close(); err != nil {
					t.Fatalf("Close() failed: %v", err)
				}
				// The recorder does not filter recordings, so every recording
				// emitted by the wrapper must belong to an enabled category.
				for _, r := range rec.all() {
					if !test.want.conn && contains(connMetricNames, r.name) {
						t.Errorf("Recorded connection metric %q while connection metrics are disabled", r.name)
					}
					if !test.want.op && contains(opMetricNames, r.name) {
						t.Errorf("Recorded op metric %q while op metrics are disabled", r.name)
					}
				}
			})
		}
	}
}

func contains(names []string, name string) bool {
	for _, n := range names {
		if n == name {
			return true
		}
	}
	return false
}

// TestWrapConn_AllCategoriesEnabled verifies that all categories are enabled
// for recorders reporting all metrics as enabled.
func (s) TestWrapConn_AllCategoriesEnabled(t *testing.T) {
	tests := []struct {
		name     string
		recorder estats.MetricsRecorder
	}{
		{name: "fake_recorder", recorder: newFakeRecorder()},
		{name: "metrics_recorder_list", recorder: istats.NewMetricsRecorderList([]gstats.Handler{newFakeRecorder()})},
		{name: "all_metrics_enabled", recorder: newFilteringRecorder(append(append(append([]string(nil), connMetricNames...), opMetricNames...), writeLatencyMetricNames...)...)},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			client, _ := newTCPConnPair(t)
			c, ok := wrap(t, client, test.recorder).(*Conn)
			if !ok {
				t.Fatalf("WrapConn() did not return a *Conn")
			}
			if !c.enableConnMetrics || !c.enableOpMetrics || !c.enableWriteLatencyMetrics {
				t.Errorf("WrapConn() category flags = (conn: %v, op: %v, writeLatency: %v), want all true", c.enableConnMetrics, c.enableOpMetrics, c.enableWriteLatencyMetrics)
			}
		})
	}
}

// TestConn_PreservedInterfaces verifies that the wrapped connection still
// implements the optional interfaces used by the transport.
func (s) TestConn_PreservedInterfaces(t *testing.T) {
	client, server := newTCPConnPair(t)
	wrapped := wrap(t, client, newFakeRecorder())

	sc, ok := wrapped.(syscall.Conn)
	if !ok {
		t.Fatalf("Wrapped conn %T does not implement syscall.Conn", wrapped)
	}
	raw, err := sc.SyscallConn()
	if err != nil || raw == nil {
		t.Fatalf("SyscallConn() = %v, %v, want non-nil RawConn and nil error", raw, err)
	}

	rr, ok := wrapped.(readyreader.Reader)
	if !ok {
		t.Fatalf("Wrapped conn %T does not implement readyreader.Reader", wrapped)
	}
	if _, err := server.Write([]byte("ping")); err != nil {
		t.Fatalf("server.Write() failed: %v", err)
	}
	pool := mem.DefaultBufferPool()
	var got []byte
	for len(got) < 4 {
		buf, n, err := rr.ReadOnReady(16, pool)
		if n > 0 {
			got = append(got, (*buf)[:n]...)
			pool.Put(buf)
		}
		if err != nil {
			t.Fatalf("ReadOnReady() failed: %v", err)
		}
	}
	if string(got) != "ping" {
		t.Fatalf("ReadOnReady() read %q, want %q", got, "ping")
	}
}

// TestConn_OpMetrics verifies the per-operation metrics recorded on
// connection creation, Write, Read, ReadOnReady and Close.
func (s) TestConn_OpMetrics(t *testing.T) {
	client, server := newTCPConnPair(t)
	rec := newFilteringRecorder(opMetricNames...)
	wrapped := wrap(t, client, rec)
	wantLabels := addrLabels(client)

	// Creation.
	if got, want := rec.values("grpc.tcp.connections_created"), []float64{1}; !cmp.Equal(got, want) {
		t.Errorf("connections_created after WrapConn = %v, want %v", got, want)
	}
	if got, want := rec.values("grpc.tcp.connection_count"), []float64{1}; !cmp.Equal(got, want) {
		t.Errorf("connection_count after WrapConn = %v, want %v", got, want)
	}

	// Write.
	if _, err := wrapped.Write([]byte("hello")); err != nil {
		t.Fatalf("Write() failed: %v", err)
	}
	if _, err := wrapped.Write(nil); err != nil {
		t.Fatalf("Write(nil) failed: %v", err)
	}
	if _, err := wrapped.Write([]byte("world!!")); err != nil {
		t.Fatalf("Write() failed: %v", err)
	}
	if got, want := rec.values("grpc.tcp.syscall_writes"), []float64{1, 1}; !cmp.Equal(got, want) {
		t.Errorf("syscall_writes = %v, want %v", got, want)
	}
	if got, want := rec.values("grpc.tcp.write_size"), []float64{5, 7}; !cmp.Equal(got, want) {
		t.Errorf("write_size = %v, want %v", got, want)
	}
	if _, err := io.ReadFull(server, make([]byte, 12)); err != nil {
		t.Fatalf("server read failed: %v", err)
	}

	// Read.
	const readData = "abcdefg"
	if _, err := server.Write([]byte(readData)); err != nil {
		t.Fatalf("server.Write() failed: %v", err)
	}
	var wantReadSizes []float64
	buf := make([]byte, len(readData))
	for total := 0; total < len(readData); {
		n, err := wrapped.Read(buf[total:])
		if err != nil {
			t.Fatalf("Read() failed: %v", err)
		}
		if n > 0 {
			wantReadSizes = append(wantReadSizes, float64(n))
		}
		total += n
	}

	// ReadOnReady.
	const readyData = "xyz"
	if _, err := server.Write([]byte(readyData)); err != nil {
		t.Fatalf("server.Write() failed: %v", err)
	}
	pool := mem.DefaultBufferPool()
	for total := 0; total < len(readyData); {
		b, n, err := wrapped.(readyreader.Reader).ReadOnReady(16, pool)
		if n > 0 {
			wantReadSizes = append(wantReadSizes, float64(n))
			pool.Put(b)
		}
		if err != nil {
			t.Fatalf("ReadOnReady() failed: %v", err)
		}
		total += n
	}

	wantReads := make([]float64, len(wantReadSizes))
	for i := range wantReads {
		wantReads[i] = 1
	}
	if got := rec.values("grpc.tcp.syscall_reads"); !cmp.Equal(got, wantReads) {
		t.Errorf("syscall_reads = %v, want %v", got, wantReads)
	}
	if got := rec.values("grpc.tcp.read_size"); !cmp.Equal(got, wantReadSizes) {
		t.Errorf("read_size = %v, want %v", got, wantReadSizes)
	}
	if got, want := rec.sum("grpc.tcp.read_size"), float64(len(readData)+len(readyData)); got != want {
		t.Errorf("Sum of read_size = %v, want %v", got, want)
	}

	// Close, twice.
	if err := wrapped.Close(); err != nil {
		t.Fatalf("Close() failed: %v", err)
	}
	if err := wrapped.Close(); err == nil {
		t.Errorf("Second Close() succeeded, want error")
	}
	if got, want := rec.values("grpc.tcp.connection_count"), []float64{1, -1}; !cmp.Equal(got, want) {
		t.Errorf("connection_count after Close() = %v, want %v", got, want)
	}
	if got, want := rec.values("grpc.tcp.connections_created"), []float64{1}; !cmp.Equal(got, want) {
		t.Errorf("connections_created after Close() = %v, want %v", got, want)
	}

	// Connection metrics are disabled, so only op metrics must be recorded.
	for _, r := range rec.all() {
		if !rec.enabled[r.name] {
			t.Errorf("Recorded disabled metric %q", r.name)
		}
	}
	verifyLabels(t, rec.all(), wantLabels)
}

// TestConn_ConnMetricsOnClose verifies that connection metrics are collected
// from TCP_INFO when the connection is closed.
func (s) TestConn_ConnMetricsOnClose(t *testing.T) {
	// The default interval is long enough for the periodic collection never
	// to happen during the test.
	client, server := newTCPConnPair(t)
	rec := newFilteringRecorder(connMetricNames...)
	wrapped := wrap(t, client, rec)
	wantLabels := addrLabels(client)

	const dataLen = 500
	if _, err := wrapped.Write(make([]byte, dataLen)); err != nil {
		t.Fatalf("Write() failed: %v", err)
	}
	if _, err := io.ReadFull(server, make([]byte, dataLen)); err != nil {
		t.Fatalf("server read failed: %v", err)
	}
	if recs := rec.all(); len(recs) != 0 {
		t.Fatalf("Recorded %v before Close() with op metrics disabled, want no recordings", recs)
	}

	if err := wrapped.Close(); err != nil {
		t.Fatalf("Close() failed: %v", err)
	}
	minRTTs := rec.values("grpc.tcp.min_rtt")
	if len(minRTTs) != 1 {
		t.Fatalf("min_rtt recordings = %v, want exactly 1", minRTTs)
	}
	if minRTTs[0] <= 0 || minRTTs[0] >= 10 {
		t.Errorf("min_rtt = %vs, want in (0s, 10s)", minRTTs[0])
	}
	if got := rec.sum("grpc.tcp.packets_sent"); got < 1 {
		t.Errorf("packets_sent = %v, want >= 1", got)
	}
	if got := rec.sum("grpc.tcp.bytes_sent") - rec.sum("grpc.tcp.bytes_retransmitted"); got != dataLen {
		t.Errorf("bytes_sent - bytes_retransmitted = %v, want %v", got, dataLen)
	}
	if got := rec.values("grpc.tcp.recurring_retransmits"); len(got) != 0 {
		t.Errorf("recurring_retransmits = %v, want no recordings on a healthy connection", got)
	}
	for _, r := range rec.all() {
		if !rec.enabled[r.name] {
			t.Errorf("Recorded metric %q while op metrics are disabled", r.name)
		}
	}
	verifyLabels(t, rec.all(), wantLabels)

	// A second Close must not collect again.
	n := len(rec.all())
	wrapped.Close()
	if got := len(rec.all()); got != n {
		t.Errorf("Second Close() recorded %d new metrics, want 0", got-n)
	}
}

// TestConn_ConnMetricsPeriodic verifies that connection metrics are collected
// periodically, that cumulative TCP_INFO counters are recorded as deltas, and
// that the periodic collection stops when the connection is closed.
func (s) TestConn_ConnMetricsPeriodic(t *testing.T) {
	overrideInterval(t, 5*time.Millisecond)
	client, server := newTCPConnPair(t)
	rec := newFilteringRecorder(connMetricNames...)
	wrapped := wrap(t, client, rec)
	wantLabels := addrLabels(client)

	ctx, cancel := context.WithTimeout(context.Background(), defaultTestTimeout)
	defer cancel()

	netBytesSent := func() float64 {
		return rec.sum("grpc.tcp.bytes_sent") - rec.sum("grpc.tcp.bytes_retransmitted")
	}

	// Wait for the first data to be reported by periodic collections.
	const firstLen = 1000
	if _, err := wrapped.Write(make([]byte, firstLen)); err != nil {
		t.Fatalf("Write() failed: %v", err)
	}
	if _, err := io.ReadFull(server, make([]byte, firstLen)); err != nil {
		t.Fatalf("server read failed: %v", err)
	}
	if err := rec.waitFor(ctx, func() bool {
		return netBytesSent() == firstLen && len(rec.values("grpc.tcp.min_rtt")) > 0 && rec.sum("grpc.tcp.packets_sent") >= 1
	}); err != nil {
		t.Fatalf("Timeout waiting for periodic collection of first write: bytes_sent=%v, min_rtt=%v, packets_sent=%v", rec.values("grpc.tcp.bytes_sent"), rec.values("grpc.tcp.min_rtt"), rec.values("grpc.tcp.packets_sent"))
	}
	packetsAfterFirst := rec.sum("grpc.tcp.packets_sent")

	// Wait for the second data to be reported. If counters were recorded
	// cumulatively rather than as deltas, the sum would exceed the total.
	const secondLen = 2000
	if _, err := wrapped.Write(make([]byte, secondLen)); err != nil {
		t.Fatalf("Write() failed: %v", err)
	}
	if _, err := io.ReadFull(server, make([]byte, secondLen)); err != nil {
		t.Fatalf("server read failed: %v", err)
	}
	if err := rec.waitFor(ctx, func() bool {
		return netBytesSent() == firstLen+secondLen && rec.sum("grpc.tcp.packets_sent") > packetsAfterFirst
	}); err != nil {
		t.Fatalf("Timeout waiting for periodic collection of second write: bytes_sent=%v, packets_sent=%v", rec.values("grpc.tcp.bytes_sent"), rec.values("grpc.tcp.packets_sent"))
	}

	// Wait for at least one more collection with no new data, which must not
	// record any counter delta.
	numMinRTT := len(rec.values("grpc.tcp.min_rtt"))
	if err := rec.waitFor(ctx, func() bool { return len(rec.values("grpc.tcp.min_rtt")) > numMinRTT }); err != nil {
		t.Fatalf("Timeout waiting for another periodic collection")
	}

	if err := wrapped.Close(); err != nil {
		t.Fatalf("Close() failed: %v", err)
	}
	if got := netBytesSent(); got != firstLen+secondLen {
		t.Errorf("bytes_sent - bytes_retransmitted after Close() = %v, want %v", got, firstLen+secondLen)
	}
	for _, name := range []string{"grpc.tcp.packets_sent", "grpc.tcp.bytes_sent", "grpc.tcp.packets_retransmitted", "grpc.tcp.bytes_retransmitted", "grpc.tcp.packets_spurious_retransmitted"} {
		for _, v := range rec.values(name) {
			if v <= 0 {
				t.Errorf("Recorded non-positive delta %v for %q", v, name)
			}
		}
	}
	for _, v := range rec.values("grpc.tcp.min_rtt") {
		if v <= 0 || v >= 10 {
			t.Errorf("min_rtt = %vs, want in (0s, 10s)", v)
		}
	}
	verifyLabels(t, rec.all(), wantLabels)

	// No collection must happen after Close.
	n := len(rec.all())
	sCtx, sCancel := context.WithTimeout(ctx, defaultTestShortTimeout)
	defer sCancel()
	if err := rec.waitFor(sCtx, func() bool { return len(rec.all()) > n }); err == nil {
		t.Errorf("Metrics recorded after Close(): %v", rec.all()[n:])
	}
}

// TestConn_ConcurrentUseAndClose exercises concurrent writes, reads, periodic
// collections and Close under the race detector.
func (s) TestConn_ConcurrentUseAndClose(t *testing.T) {
	overrideInterval(t, 5*time.Millisecond)
	client, server := newTCPConnPair(t)
	rec := newFakeRecorder()
	wrapped := wrap(t, client, rec)

	ctx, cancel := context.WithTimeout(context.Background(), defaultTestTimeout)
	defer cancel()

	// The server echoes everything back until the client closes.
	echoDone := make(chan struct{})
	go func() {
		defer close(echoDone)
		io.Copy(server, server)
	}()
	readDone := make(chan struct{})
	go func() {
		defer close(readDone)
		io.Copy(io.Discard, wrapped)
	}()

	const numWrites = 50
	writeDone := make(chan struct{})
	go func() {
		defer close(writeDone)
		for i := 0; i < numWrites; i++ {
			if _, err := wrapped.Write(make([]byte, 100)); err != nil {
				return
			}
		}
	}()

	if err := rec.waitFor(ctx, func() bool { return len(rec.values("grpc.tcp.min_rtt")) >= 2 }); err != nil {
		t.Fatalf("Timeout waiting for periodic collections")
	}
	<-writeDone
	// Wait for all echoed data to be read through the wrapper (io.Copy must use
	// Conn.Read, not a promoted WriteTo bypassing the metrics).
	const totalBytes = numWrites * 100
	if err := rec.waitFor(ctx, func() bool { return rec.sum("grpc.tcp.read_size") == totalBytes }); err != nil {
		t.Fatalf("Timeout waiting for read metrics: sum of read_size = %v, want %v", rec.sum("grpc.tcp.read_size"), totalBytes)
	}
	if err := wrapped.Close(); err != nil {
		t.Fatalf("Close() failed: %v", err)
	}
	<-readDone
	server.Close()
	<-echoDone

	if got, want := rec.sum("grpc.tcp.connection_count"), 0.0; got != want {
		t.Errorf("Sum of connection_count after Close() = %v, want %v", got, want)
	}
	if got, want := rec.sum("grpc.tcp.write_size"), float64(totalBytes); got != want {
		t.Errorf("Sum of write_size = %v, want %v", got, want)
	}
	if got, want := len(rec.values("grpc.tcp.syscall_writes")), numWrites; got != want {
		t.Errorf("Number of syscall_writes recordings = %v, want %v", got, want)
	}
	if got, want := rec.sum("grpc.tcp.read_size"), float64(totalBytes); got != want {
		t.Errorf("Sum of read_size = %v, want %v", got, want)
	}
	reads := rec.values("grpc.tcp.syscall_reads")
	if len(reads) == 0 {
		t.Errorf("No syscall_reads recorded, want at least 1")
	}
	if got, want := len(reads), len(rec.values("grpc.tcp.read_size")); got != want {
		t.Errorf("Number of syscall_reads recordings = %v, want %v (one per read_size recording)", got, want)
	}
	if got, want := rec.sum("grpc.tcp.syscall_reads"), float64(len(reads)); got != want {
		t.Errorf("Sum of syscall_reads = %v, want %v", got, want)
	}
}

// TestRecordTCPInfo verifies the metrics recorded from TCP_INFO snapshots,
// including delta computation and the gating of delivery_rate, min_rtt and
// recurring_retransmits.
func (s) TestRecordTCPInfo(t *testing.T) {
	labels := []string{"10.0.0.1", "1000", "10.0.0.2", "2000"}
	newInfo := func(f func(*tcpInfo)) *tcpInfo {
		info := &tcpInfo{}
		f(info)
		return info
	}

	steps := []struct {
		desc    string
		info    *tcpInfo
		isClose bool
		want    []record
	}{
		{
			desc: "first collection records counters from zero",
			info: newInfo(func(i *tcpInfo) {
				i.Min_rtt = 1500
				i.Delivery_rate = 1000000
				i.Data_segs_out = 10
				i.Total_retrans = 1
				i.Bytes_sent = 1000
				i.Bytes_retrans = 100
				i.Retransmits = 2 // Not recorded for periodic collections.
			}),
			want: []record{
				{name: "grpc.tcp.min_rtt", value: float64(1500) * 1e-6, labels: labels},
				{name: "grpc.tcp.delivery_rate", value: 1000000, labels: labels},
				{name: "grpc.tcp.packets_sent", value: 10, labels: labels},
				{name: "grpc.tcp.packets_retransmitted", value: 1, labels: labels},
				{name: "grpc.tcp.bytes_sent", value: 1000, labels: labels},
				{name: "grpc.tcp.bytes_retransmitted", value: 100, labels: labels},
			},
		},
		{
			desc: "deltas only, app-limited delivery rate and zero min_rtt skipped",
			info: newInfo(func(i *tcpInfo) {
				i.Min_rtt = 0
				i.Delivery_rate = 5000
				i.deliveryRateAppLimited = true
				i.Data_segs_out = 25
				i.Total_retrans = 1
				i.Dsack_dups = 3
				i.Bytes_sent = 4000
				i.Bytes_retrans = 100
			}),
			want: []record{
				{name: "grpc.tcp.packets_sent", value: 15, labels: labels},
				{name: "grpc.tcp.packets_spurious_retransmitted", value: 3, labels: labels},
				{name: "grpc.tcp.bytes_sent", value: 3000, labels: labels},
			},
		},
		{
			desc: "unchanged counters and unset min_rtt record nothing but delivery rate",
			info: newInfo(func(i *tcpInfo) {
				i.Min_rtt = math.MaxUint32
				i.Delivery_rate = 0
				i.Data_segs_out = 25
				i.Total_retrans = 1
				i.Dsack_dups = 3
				i.Bytes_sent = 4000
				i.Bytes_retrans = 100
			}),
			want: []record{
				{name: "grpc.tcp.delivery_rate", value: 0, labels: labels},
			},
		},
		{
			desc: "decreasing counters are not recorded",
			info: newInfo(func(i *tcpInfo) {
				i.deliveryRateAppLimited = true
				i.Data_segs_out = 20
				i.Total_retrans = 0
				i.Dsack_dups = 1
				i.Bytes_sent = 3000
				i.Bytes_retrans = 50
			}),
			want: nil,
		},
		{
			desc: "deltas are computed from the last snapshot, even if it decreased",
			info: newInfo(func(i *tcpInfo) {
				i.deliveryRateAppLimited = true
				i.Data_segs_out = 22
				i.Total_retrans = 2
				i.Dsack_dups = 1
				i.Bytes_sent = 3500
				i.Bytes_retrans = 80
			}),
			want: []record{
				{name: "grpc.tcp.packets_sent", value: 2, labels: labels},
				{name: "grpc.tcp.packets_retransmitted", value: 2, labels: labels},
				{name: "grpc.tcp.bytes_sent", value: 500, labels: labels},
				{name: "grpc.tcp.bytes_retransmitted", value: 30, labels: labels},
			},
		},
		{
			desc: "close collection records recurring_retransmits",
			info: newInfo(func(i *tcpInfo) {
				i.deliveryRateAppLimited = true
				i.Data_segs_out = 22
				i.Total_retrans = 2
				i.Dsack_dups = 1
				i.Bytes_sent = 3500
				i.Bytes_retrans = 80
				i.Retransmits = 4
			}),
			isClose: true,
			want: []record{
				{name: "grpc.tcp.recurring_retransmits", value: 4, labels: labels},
			},
		},
	}

	rec := newFakeRecorder()
	c := &Conn{recorder: rec, labels: labels}
	for _, step := range steps {
		n := len(rec.all())
		c.tcpInfoMu.Lock()
		c.recordTCPInfoLocked(step.info, step.isClose)
		c.tcpInfoMu.Unlock()
		got := rec.all()[n:]
		if diff := cmp.Diff(step.want, got, cmp.AllowUnexported(record{}), cmpopts.EquateEmpty()); diff != "" {
			t.Errorf("Step %q: unexpected recordings (-want +got):\n%s", step.desc, diff)
		}
	}
}

// TestRecordTCPInfo_NoRecurringRetransmitsOnCleanClose verifies that
// recurring_retransmits is not recorded on close if there are no outstanding
// retransmits.
func (s) TestRecordTCPInfo_NoRecurringRetransmitsOnCleanClose(t *testing.T) {
	rec := newFakeRecorder()
	c := &Conn{recorder: rec, labels: []string{"", "", "", ""}}
	c.tcpInfoMu.Lock()
	c.recordTCPInfoLocked(&tcpInfo{deliveryRateAppLimited: true}, true)
	c.tcpInfoMu.Unlock()
	if got := rec.all(); len(got) != 0 {
		t.Errorf("recordTCPInfoLocked() on clean close recorded %v, want nothing", got)
	}
}

// TestGetTCPInfo verifies that TCP_INFO can be queried on a TCP socket and
// fails on a non-TCP socket.
func (s) TestGetTCPInfo(t *testing.T) {
	client, server := newTCPConnPair(t)
	const dataLen = 100
	if _, err := client.Write(make([]byte, dataLen)); err != nil {
		t.Fatalf("Write() failed: %v", err)
	}
	if _, err := io.ReadFull(server, make([]byte, dataLen)); err != nil {
		t.Fatalf("server read failed: %v", err)
	}

	raw, err := client.SyscallConn()
	if err != nil {
		t.Fatalf("SyscallConn() failed: %v", err)
	}
	var info *tcpInfo
	var infoErr error
	if err := raw.Control(func(fd uintptr) { info, infoErr = getTCPInfo(fd) }); err != nil {
		t.Fatalf("Control() failed: %v", err)
	}
	if infoErr != nil {
		t.Fatalf("getTCPInfo() failed: %v", infoErr)
	}
	// TCP_ESTABLISHED, from include/net/tcp_states.h.
	const tcpEstablished = 1
	if info.State != tcpEstablished {
		t.Errorf("getTCPInfo().State = %d, want %d (established)", info.State, tcpEstablished)
	}
	if info.Bytes_sent < dataLen {
		t.Errorf("getTCPInfo().Bytes_sent = %d, want >= %d", info.Bytes_sent, dataLen)
	}
	if info.Data_segs_out < 1 {
		t.Errorf("getTCPInfo().Data_segs_out = %d, want >= 1", info.Data_segs_out)
	}

	udp, err := net.ListenPacket("udp", "localhost:0")
	if err != nil {
		t.Fatalf("net.ListenPacket() failed: %v", err)
	}
	defer udp.Close()
	udpRaw, err := udp.(*net.UDPConn).SyscallConn()
	if err != nil {
		t.Fatalf("SyscallConn() failed: %v", err)
	}
	if err := udpRaw.Control(func(fd uintptr) { _, infoErr = getTCPInfo(fd) }); err != nil {
		t.Fatalf("Control() failed: %v", err)
	}
	if infoErr == nil {
		t.Errorf("getTCPInfo() on a UDP socket succeeded, want error")
	}
}

// TestIsMetricEnabled_DefaultFallback verifies that, for recorders that do not
// implement IsMetricEnabled, a metric is enabled only if it is enabled by
// default.
func (s) TestIsMetricEnabled_DefaultFallback(t *testing.T) {
	tmr := stats.NewTestMetricsRecorder()
	if !isMetricEnabled(tmr, &estats.MetricDescriptor{Name: "default_metric", Default: true}) {
		t.Errorf("isMetricEnabled(TestMetricsRecorder, Default: true) = false, want true")
	}
	if isMetricEnabled(tmr, &estats.MetricDescriptor{Name: "non_default_metric", Default: false}) {
		t.Errorf("isMetricEnabled(TestMetricsRecorder, Default: false) = true, want false")
	}
	// Recorders implementing IsMetricEnabled are not subject to the fallback.
	if !isMetricEnabled(newFakeRecorder(), &estats.MetricDescriptor{Name: "non_default_metric", Default: false}) {
		t.Errorf("isMetricEnabled(fakeRecorder, Default: false) = false, want true")
	}
	if isMetricEnabled(newFilteringRecorder(), &estats.MetricDescriptor{Name: "default_metric", Default: true}) {
		t.Errorf("isMetricEnabled(fakeRecorder with nothing enabled, Default: true) = true, want false")
	}
}
