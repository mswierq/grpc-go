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
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/google/go-cmp/cmp"
	"github.com/google/go-cmp/cmp/cmpopts"
	"golang.org/x/sys/unix"
	"google.golang.org/grpc/mem"
)

// latencyAndWriteMetricNames enables per-write latency metrics and the op
// metrics counting write chunks.
var latencyAndWriteMetricNames = []string{
	"grpc.tcp.sender_latency",
	"grpc.tcp.transfer_latency",
	"grpc.tcp.syscall_writes",
	"grpc.tcp.write_size",
}

// overrideLatencyPeriod sets LatencyRecordPeriod for the duration of the test.
func overrideLatencyPeriod(t *testing.T, p int) {
	t.Helper()
	orig := LatencyRecordPeriod
	LatencyRecordPeriod = p
	t.Cleanup(func() { LatencyRecordPeriod = orig })
}

// timestamp is a timestamp reported by the kernel on the error queue.
type timestamp struct {
	tsType uint32
	seqNo  uint32
	// offset is the time of the timestamp relative to a base time.
	offset time.Duration
}

func secs(d time.Duration) float64 { return d.Seconds() }

// TestProcessTimestamp verifies the timestamp state machine of traced buffers
// using synthetic timestamps.
func (s) TestProcessTimestamp(t *testing.T) {
	addr := []string{"10.0.0.1", "1000", "10.0.0.2", "2000"}
	withSize := func(label string) []string { return append([]string{label}, addr...) }
	sender := func(d time.Duration) record {
		return record{name: "grpc.tcp.sender_latency", value: secs(d), labels: addr}
	}
	transfer := func(d time.Duration, label string) record {
		return record{name: "grpc.tcp.transfer_latency", value: secs(d), labels: withSize(label)}
	}
	ms := time.Millisecond

	type buf struct {
		schedSndSeqNo, ackSeqNo uint32
		label                   string
	}
	tests := []struct {
		name          string
		bufs          []buf
		timestamps    []timestamp
		want          []record
		wantRemaining int
	}{
		{
			name: "one_chunk_in_order",
			bufs: []buf{{99, 99, "1024"}},
			timestamps: []timestamp{
				{unix.SCM_TSTAMP_SCHED, 99, 0},
				{unix.SCM_TSTAMP_SND, 99, 1 * ms},
				{unix.SCM_TSTAMP_ACK, 99, 5 * ms},
			},
			want: []record{sender(1 * ms), transfer(4*ms, "1024")},
		},
		{
			name: "one_chunk_snd_before_sched",
			bufs: []buf{{99, 99, "1024"}},
			timestamps: []timestamp{
				{unix.SCM_TSTAMP_SND, 99, 2 * ms},
				{unix.SCM_TSTAMP_SCHED, 99, 0},
				{unix.SCM_TSTAMP_ACK, 99, 7 * ms},
			},
			want: []record{sender(2 * ms), transfer(5*ms, "1024")},
		},
		{
			name: "one_chunk_incomplete",
			bufs: []buf{{99, 99, "1024"}},
			timestamps: []timestamp{
				{unix.SCM_TSTAMP_SCHED, 99, 0},
				{unix.SCM_TSTAMP_SND, 99, 1 * ms},
			},
			want:          []record{sender(1 * ms)},
			wantRemaining: 1,
		},
		{
			name: "two_chunks_in_order",
			bufs: []buf{{1023, 8191, "8192"}},
			timestamps: []timestamp{
				{unix.SCM_TSTAMP_SCHED, 1023, 0},
				{unix.SCM_TSTAMP_SND, 1023, 1 * ms},
				// ACK of the first chunk only does not complete the write.
				{unix.SCM_TSTAMP_ACK, 1023, 3 * ms},
				{unix.SCM_TSTAMP_ACK, 8191, 10 * ms},
			},
			want: []record{sender(1 * ms), transfer(9*ms, "8192")},
		},
		{
			name: "two_chunks_snd_before_sched",
			bufs: []buf{{1023, 65535, "65536"}},
			timestamps: []timestamp{
				{unix.SCM_TSTAMP_SND, 1023, 3 * ms},
				{unix.SCM_TSTAMP_SCHED, 1023, 1 * ms},
				{unix.SCM_TSTAMP_ACK, 65535, 20 * ms},
			},
			want: []record{sender(2 * ms), transfer(17*ms, "65536")},
		},
		{
			name: "two_chunks_ack_before_sched",
			bufs: []buf{{1023, 8191, "8192"}},
			timestamps: []timestamp{
				{unix.SCM_TSTAMP_SND, 1023, 1 * ms},
				{unix.SCM_TSTAMP_ACK, 8191, 4 * ms},
				// The buffer was completed by the ACK timestamp; a late SCHED
				// timestamp is ignored.
				{unix.SCM_TSTAMP_SCHED, 1023, 0},
			},
			want: []record{transfer(3*ms, "8192")},
		},
		{
			name: "ack_before_snd_discards_buffer",
			bufs: []buf{{99, 99, "1024"}},
			timestamps: []timestamp{
				{unix.SCM_TSTAMP_SCHED, 99, 0},
				{unix.SCM_TSTAMP_ACK, 99, 4 * ms},
				{unix.SCM_TSTAMP_SND, 99, 1 * ms},
			},
			want: nil,
		},
		{
			name: "timestamps_for_later_bytes_apply",
			bufs: []buf{{99, 99, "1024"}},
			timestamps: []timestamp{
				{unix.SCM_TSTAMP_SCHED, 150, 0},
				{unix.SCM_TSTAMP_SND, 150, 1 * ms},
				{unix.SCM_TSTAMP_ACK, 500, 2 * ms},
			},
			want: []record{sender(1 * ms), transfer(1*ms, "1024")},
		},
		{
			name: "timestamps_for_earlier_bytes_ignored",
			bufs: []buf{{99, 99, "1024"}},
			timestamps: []timestamp{
				{unix.SCM_TSTAMP_SCHED, 98, 0},
				{unix.SCM_TSTAMP_SND, 98, 1 * ms},
				{unix.SCM_TSTAMP_ACK, 98, 2 * ms},
			},
			want:          nil,
			wantRemaining: 1,
		},
		{
			name: "one_timestamp_completes_multiple_buffers",
			bufs: []buf{{99, 99, "1024"}, {1123, 2047, "1024"}},
			timestamps: []timestamp{
				{unix.SCM_TSTAMP_SCHED, 2047, 0},
				{unix.SCM_TSTAMP_SND, 2047, 1 * ms},
				{unix.SCM_TSTAMP_ACK, 2047, 3 * ms},
			},
			want: []record{
				sender(1 * ms), sender(1 * ms),
				transfer(2*ms, "1024"), transfer(2*ms, "1024"),
			},
		},
		{
			name: "partial_ack_completes_first_buffer_only",
			bufs: []buf{{99, 99, "1024"}, {1123, 2047, "8192"}},
			timestamps: []timestamp{
				{unix.SCM_TSTAMP_SCHED, 2047, 0},
				{unix.SCM_TSTAMP_SND, 2047, 1 * ms},
				{unix.SCM_TSTAMP_ACK, 1500, 3 * ms},
			},
			want: []record{
				sender(1 * ms), sender(1 * ms),
				transfer(2*ms, "1024"),
			},
			wantRemaining: 1,
		},
		{
			name: "seq_wraparound",
			bufs: []buf{{math.MaxUint32 - 9, 5, "65536"}},
			timestamps: []timestamp{
				{unix.SCM_TSTAMP_SCHED, math.MaxUint32, 0},
				{unix.SCM_TSTAMP_SND, math.MaxUint32, 1 * ms},
				// Before the end of the second chunk, across the wraparound.
				{unix.SCM_TSTAMP_ACK, math.MaxUint32, 2 * ms},
				{unix.SCM_TSTAMP_ACK, 4, 3 * ms},
				{unix.SCM_TSTAMP_ACK, 5, 6 * ms},
			},
			want: []record{sender(1 * ms), transfer(5*ms, "65536")},
		},
		{
			name: "seq_wraparound_timestamp_after_wrap",
			bufs: []buf{{math.MaxUint32 - 9, math.MaxUint32 - 9, "1024"}},
			timestamps: []timestamp{
				{unix.SCM_TSTAMP_SCHED, 2, 0},
				{unix.SCM_TSTAMP_SND, 2, 1 * ms},
				{unix.SCM_TSTAMP_ACK, 2, 4 * ms},
			},
			want: []record{sender(1 * ms), transfer(3*ms, "1024")},
		},
		{
			name: "negative_sender_latency_not_recorded",
			bufs: []buf{{99, 99, "1024"}},
			timestamps: []timestamp{
				{unix.SCM_TSTAMP_SCHED, 99, 2 * ms},
				{unix.SCM_TSTAMP_SND, 99, 0},
				{unix.SCM_TSTAMP_ACK, 99, 5 * ms},
			},
			want: []record{transfer(5*ms, "1024")},
		},
		{
			name: "negative_transfer_latency_not_recorded",
			bufs: []buf{{99, 99, "1024"}},
			timestamps: []timestamp{
				{unix.SCM_TSTAMP_SCHED, 99, 0},
				{unix.SCM_TSTAMP_SND, 99, 5 * ms},
				{unix.SCM_TSTAMP_ACK, 99, 1 * ms},
			},
			want: []record{sender(5 * ms)},
		},
		{
			name: "zero_latencies_recorded",
			bufs: []buf{{99, 99, "1024"}},
			timestamps: []timestamp{
				{unix.SCM_TSTAMP_SCHED, 99, 1 * ms},
				{unix.SCM_TSTAMP_SND, 99, 1 * ms},
				{unix.SCM_TSTAMP_ACK, 99, 1 * ms},
			},
			want: []record{sender(0), transfer(0, "1024")},
		},
		{
			name: "duplicate_timestamps_ignored",
			bufs: []buf{{99, 99, "1024"}},
			timestamps: []timestamp{
				{unix.SCM_TSTAMP_SCHED, 99, 0},
				{unix.SCM_TSTAMP_SCHED, 99, 1 * ms},
				{unix.SCM_TSTAMP_SND, 99, 2 * ms},
				{unix.SCM_TSTAMP_SND, 99, 3 * ms},
				{unix.SCM_TSTAMP_ACK, 99, 6 * ms},
			},
			want: []record{sender(2 * ms), transfer(4*ms, "1024")},
		},
		{
			name: "unknown_timestamp_type_ignored",
			bufs: []buf{{99, 99, "1024"}},
			timestamps: []timestamp{
				{unix.SCM_TSTAMP_SCHED, 99, 0},
				{unix.SCM_TSTAMP_SND, 99, 1 * ms},
				{42, 99, 2 * ms},
			},
			want:          []record{sender(1 * ms)},
			wantRemaining: 1,
		},
	}
	base := time.Unix(1700000000, 0)
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			rec := newFakeRecorder()
			c := &Conn{recorder: rec, labels: addr}
			for _, b := range test.bufs {
				c.addTracedBuffer(b.schedSndSeqNo, b.ackSeqNo, b.label)
			}
			if got, want := c.numTracedBuffers.Load(), int32(len(test.bufs)); got != want {
				t.Fatalf("numTracedBuffers after addTracedBuffer = %d, want %d", got, want)
			}
			c.errQueueMu.Lock()
			for _, ts := range test.timestamps {
				c.processTimestampLocked(ts.tsType, ts.seqNo, base.Add(ts.offset))
			}
			remaining := len(c.tracedBuffers)
			c.errQueueMu.Unlock()

			if diff := cmp.Diff(test.want, rec.all(), cmp.AllowUnexported(record{}), cmpopts.EquateEmpty()); diff != "" {
				t.Errorf("Unexpected recordings (-want +got):\n%s", diff)
			}
			if remaining != test.wantRemaining {
				t.Errorf("Remaining traced buffers = %d, want %d", remaining, test.wantRemaining)
			}
			if got := c.numTracedBuffers.Load(); got != int32(test.wantRemaining) {
				t.Errorf("numTracedBuffers = %d, want %d", got, test.wantRemaining)
			}
		})
	}
}

// TestEvictStaleTracedBuffers verifies that traced buffers waiting for their
// timestamps for longer than tracedBufferTimeout are discarded.
func (s) TestEvictStaleTracedBuffers(t *testing.T) {
	rec := newFakeRecorder()
	c := &Conn{recorder: rec, labels: []string{"", "", "", ""}}
	c.addTracedBuffer(99, 99, "1024")
	c.addTracedBuffer(199, 199, "1024")
	c.addTracedBuffer(299, 299, "1024")

	c.errQueueMu.Lock()
	defer c.errQueueMu.Unlock()
	now := time.Now()
	c.tracedBuffers[0].createdAt = now.Add(-tracedBufferTimeout - time.Second)
	c.tracedBuffers[1].createdAt = now.Add(-tracedBufferTimeout) // Exactly at the timeout: kept.
	c.tracedBuffers[2].createdAt = now

	c.evictStaleTracedBuffersLocked(now)
	var gotSeqNos []uint32
	for _, tb := range c.tracedBuffers {
		gotSeqNos = append(gotSeqNos, tb.schedSndSeqNo)
	}
	if want := []uint32{199, 299}; !cmp.Equal(gotSeqNos, want) {
		t.Errorf("Traced buffers after eviction = %v, want %v", gotSeqNos, want)
	}
	if got := c.numTracedBuffers.Load(); got != 2 {
		t.Errorf("numTracedBuffers after eviction = %d, want 2", got)
	}

	c.evictStaleTracedBuffersLocked(now.Add(tracedBufferTimeout + time.Nanosecond))
	if got := len(c.tracedBuffers); got != 0 {
		t.Errorf("Traced buffers after evicting all = %d, want 0", got)
	}
	if got := c.numTracedBuffers.Load(); got != 0 {
		t.Errorf("numTracedBuffers after evicting all = %d, want 0", got)
	}

	// An evicted buffer must not be completed by late timestamps.
	c.processTimestampLocked(unix.SCM_TSTAMP_SCHED, 99, now)
	c.processTimestampLocked(unix.SCM_TSTAMP_SND, 99, now)
	c.processTimestampLocked(unix.SCM_TSTAMP_ACK, 99, now)
	if got := rec.all(); len(got) != 0 {
		t.Errorf("Recorded %v for evicted buffers, want nothing", got)
	}
}

// startDiscardServer reads and discards everything from conn until it is
// closed. The returned channel is closed when the reader exits.
func startDiscardServer(conn io.Reader) <-chan struct{} {
	done := make(chan struct{})
	go func() {
		defer close(done)
		io.Copy(io.Discard, conn)
	}()
	return done
}

// newLatencyConn returns a wrapped loopback connection with per-write latency
// metrics enabled, along with its recorder and the expected values of its
// address labels. The peer discards all data. The test is skipped if
// SO_TIMESTAMPING is not supported.
func newLatencyConn(t *testing.T) (*Conn, *fakeRecorder, []string) {
	t.Helper()
	client, server := newTCPConnPair(t)
	rec := newFilteringRecorder(latencyAndWriteMetricNames...)
	c, ok := WrapConn(client, rec).(*Conn)
	if !ok {
		t.Fatalf("WrapConn() did not return a *Conn")
	}
	serverDone := startDiscardServer(server)
	t.Cleanup(func() {
		c.Close()
		server.Close()
		<-serverDone
	})
	if !c.enableWriteLatencyMetrics {
		t.Skip("SO_TIMESTAMPING is not supported in this environment")
	}
	return c, rec, addrLabels(client)
}

// waitForTransferLatencies drains the error queue of c until at least n
// transfer latencies are recorded.
func waitForTransferLatencies(ctx context.Context, t *testing.T, c *Conn, rec *fakeRecorder, n int) {
	t.Helper()
	for ; ctx.Err() == nil; <-time.After(time.Millisecond) {
		c.drainErrQueue()
		if len(rec.values("grpc.tcp.transfer_latency")) >= n {
			return
		}
	}
	t.Fatalf("Timeout waiting for %d transfer latencies; got recordings: %v", n, rec.all())
}

// TestSampledWrites verifies that sampled writes are split in chunks as
// specified in gRFC A80 and that the per-write latency metrics are recorded
// with the expected labels, using a real loopback connection.
func (s) TestSampledWrites(t *testing.T) {
	overrideLatencyPeriod(t, 1)
	tests := []struct {
		name       string
		writeLen   int
		wantChunks []float64
		wantLabel  string
	}{
		{name: "100B", writeLen: 100, wantChunks: []float64{100}, wantLabel: "1024"},
		{name: "1024B", writeLen: 1024, wantChunks: []float64{1024}, wantLabel: "1024"},
		{name: "2000B", writeLen: 2000, wantChunks: []float64{1024, 976}, wantLabel: "1024"},
		{name: "8192B", writeLen: 8192, wantChunks: []float64{1024, 7168}, wantLabel: "8192"},
		{name: "10000B", writeLen: 10000, wantChunks: []float64{1024, 7168, 1808}, wantLabel: "8192"},
		{name: "100000B", writeLen: 100000, wantChunks: []float64{1024, 64512, 34464}, wantLabel: "65536"},
		{name: "300000B", writeLen: 300000, wantChunks: []float64{1024, 261120, 37856}, wantLabel: "262144"},
		// The second chunk exceeds the socket send buffer, so the kernel
		// accepts it in several partial sendmsg calls.
		{name: "2500000B", writeLen: 2500000, wantChunks: []float64{1024, 2096128, 402848}, wantLabel: "2097152"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), defaultTestTimeout)
			defer cancel()
			c, rec, wantAddr := newLatencyConn(t)

			n, err := c.Write(make([]byte, test.writeLen))
			if err != nil || n != test.writeLen {
				t.Fatalf("Write() = %d, %v, want %d, nil", n, err, test.writeLen)
			}
			if got := rec.values("grpc.tcp.syscall_writes"); len(got) != len(test.wantChunks) {
				t.Errorf("syscall_writes recordings = %v, want %d", got, len(test.wantChunks))
			}
			if got := rec.values("grpc.tcp.write_size"); !cmp.Equal(got, test.wantChunks) {
				t.Errorf("write_size = %v, want %v", got, test.wantChunks)
			}
			c.writeMu.Lock()
			seqNo := c.seqNo
			c.writeMu.Unlock()
			if seqNo != uint32(test.writeLen) {
				t.Errorf("seqNo after Write() = %d, want %d", seqNo, test.writeLen)
			}

			waitForTransferLatencies(ctx, t, c, rec, 1)

			senders := rec.values("grpc.tcp.sender_latency")
			if len(senders) != 1 {
				t.Fatalf("sender_latency recordings = %v, want exactly 1", senders)
			}
			if senders[0] < 0 || senders[0] > defaultTestTimeout.Seconds() {
				t.Errorf("sender_latency = %vs, want in [0, %vs]", senders[0], defaultTestTimeout.Seconds())
			}
			transfers := rec.values("grpc.tcp.transfer_latency")
			if len(transfers) != 1 {
				t.Fatalf("transfer_latency recordings = %v, want exactly 1", transfers)
			}
			if transfers[0] < 0 || transfers[0] > defaultTestTimeout.Seconds() {
				t.Errorf("transfer_latency = %vs, want in [0, %vs]", transfers[0], defaultTestTimeout.Seconds())
			}
			for _, r := range rec.all() {
				want := wantAddr
				if r.name == "grpc.tcp.transfer_latency" {
					want = append([]string{test.wantLabel}, wantAddr...)
				}
				if !cmp.Equal(r.labels, want) {
					t.Errorf("Labels of %q = %v, want %v", r.name, r.labels, want)
				}
			}
			if got := c.numTracedBuffers.Load(); got != 0 {
				t.Errorf("numTracedBuffers after completion = %d, want 0", got)
			}
		})
	}
}

// TestSamplingPeriod verifies that only one write out of LatencyRecordPeriod
// is sampled, and that unsampled writes are not split.
func (s) TestSamplingPeriod(t *testing.T) {
	const period = 5
	overrideLatencyPeriod(t, period)
	ctx, cancel := context.WithTimeout(context.Background(), defaultTestTimeout)
	defer cancel()
	c, rec, _ := newLatencyConn(t)

	// Make the sampling deterministic: writes number 5 and 10 are sampled.
	c.writeMu.Lock()
	c.writesCounter = 0
	c.writeMu.Unlock()

	const numWrites = 2 * period
	const writeLen = 2000
	for i := 0; i < numWrites; i++ {
		if _, err := c.Write(make([]byte, writeLen)); err != nil {
			t.Fatalf("Write() failed: %v", err)
		}
		// Unsampled writes are a single chunk; sampled ones are split in
		// two: 1024 + 976.
		var want []float64
		for j := 0; j <= i; j++ {
			if (j+1)%period == 0 {
				want = append(want, 1024, 976)
			} else {
				want = append(want, writeLen)
			}
		}
		if got := rec.values("grpc.tcp.write_size"); !cmp.Equal(got, want) {
			t.Fatalf("write_size after %d writes = %v, want %v", i+1, got, want)
		}
	}
	c.writeMu.Lock()
	seqNo := c.seqNo
	c.writeMu.Unlock()
	if seqNo != numWrites*writeLen {
		t.Errorf("seqNo = %d, want %d", seqNo, numWrites*writeLen)
	}

	waitForTransferLatencies(ctx, t, c, rec, numWrites/period)
	if got := len(rec.values("grpc.tcp.sender_latency")); got != numWrites/period {
		t.Errorf("sender_latency recordings = %d, want %d", got, numWrites/period)
	}
	if got := c.numTracedBuffers.Load(); got != 0 {
		t.Errorf("numTracedBuffers = %d, want 0", got)
	}

	// No more measurement must be recorded.
	c.drainErrQueue()
	if got := len(rec.values("grpc.tcp.transfer_latency")); got != numWrites/period {
		t.Errorf("transfer_latency recordings = %d, want %d", got, numWrites/period)
	}
}

// TestSamplingPeriod_RandomStart verifies that whatever the initial position
// in the sampling period, exactly one write out of LatencyRecordPeriod is
// sampled.
func (s) TestSamplingPeriod_RandomStart(t *testing.T) {
	const period = 5
	overrideLatencyPeriod(t, period)
	ctx, cancel := context.WithTimeout(context.Background(), defaultTestTimeout)
	defer cancel()
	c, rec, _ := newLatencyConn(t)

	const numWrites = 3 * period
	for i := 0; i < numWrites; i++ {
		if _, err := c.Write(make([]byte, 100)); err != nil {
			t.Fatalf("Write() failed: %v", err)
		}
	}
	waitForTransferLatencies(ctx, t, c, rec, numWrites/period)
	c.drainErrQueue()
	if got := len(rec.values("grpc.tcp.transfer_latency")); got != numWrites/period {
		t.Errorf("transfer_latency recordings = %d, want %d", got, numWrites/period)
	}
	if got := len(rec.values("grpc.tcp.syscall_writes")); got != numWrites {
		t.Errorf("syscall_writes recordings = %d, want %d (100B writes are never split)", got, numWrites)
	}
}

// TestErrQueueDrainedByTimer verifies that the periodic per-connection metrics
// timer drains the error queue, so that latencies are recorded without further
// reads or writes.
func (s) TestErrQueueDrainedByTimer(t *testing.T) {
	overrideLatencyPeriod(t, 1)
	overrideInterval(t, 5*time.Millisecond)
	ctx, cancel := context.WithTimeout(context.Background(), defaultTestTimeout)
	defer cancel()

	client, server := newTCPConnPair(t)
	rec := newFilteringRecorder(append([]string{"grpc.tcp.min_rtt"}, latencyAndWriteMetricNames...)...)
	c, ok := WrapConn(client, rec).(*Conn)
	if !ok {
		t.Fatalf("WrapConn() did not return a *Conn")
	}
	serverDone := startDiscardServer(server)
	defer func() {
		c.Close()
		server.Close()
		<-serverDone
	}()
	if !c.enableWriteLatencyMetrics {
		t.Skip("SO_TIMESTAMPING is not supported in this environment")
	}

	if _, err := c.Write(make([]byte, 100)); err != nil {
		t.Fatalf("Write() failed: %v", err)
	}
	if err := rec.waitFor(ctx, func() bool { return len(rec.values("grpc.tcp.transfer_latency")) == 1 }); err != nil {
		t.Fatalf("Timeout waiting for the timer to record transfer latency; recordings: %v", rec.all())
	}
}

// TestCloseErrQueue verifies that closing the error queue discards pending
// traced buffers and prevents further tracing.
func (s) TestCloseErrQueue(t *testing.T) {
	overrideLatencyPeriod(t, 1)
	c, rec, _ := newLatencyConn(t)

	// Buffers far ahead of the socket sequence number never complete.
	c.addTracedBuffer(1<<30, 1<<30, "1024")
	c.addTracedBuffer(1<<31, 1<<31, "8192")
	if got := c.numTracedBuffers.Load(); got != 2 {
		t.Fatalf("numTracedBuffers = %d, want 2", got)
	}

	c.closeErrQueue()
	c.errQueueMu.Lock()
	closed, remaining := c.errQueueClosed, len(c.tracedBuffers)
	c.errQueueMu.Unlock()
	if !closed {
		t.Errorf("errQueueClosed = false after closeErrQueue(), want true")
	}
	if remaining != 0 {
		t.Errorf("Traced buffers after closeErrQueue() = %d, want 0", remaining)
	}
	if got := c.numTracedBuffers.Load(); got != 0 {
		t.Errorf("numTracedBuffers after closeErrQueue() = %d, want 0", got)
	}

	c.addTracedBuffer(10, 10, "1024")
	c.errQueueMu.Lock()
	remaining = len(c.tracedBuffers)
	c.errQueueMu.Unlock()
	if remaining != 0 {
		t.Errorf("Traced buffers after addTracedBuffer() on closed queue = %d, want 0", remaining)
	}

	// Sampled writes after closing the queue still succeed but trace nothing.
	if _, err := c.Write(make([]byte, 100)); err != nil {
		t.Fatalf("Write() failed: %v", err)
	}
	if got := c.numTracedBuffers.Load(); got != 0 {
		t.Errorf("numTracedBuffers after Write() on closed queue = %d, want 0", got)
	}
	c.drainErrQueue()
	if got := rec.values("grpc.tcp.transfer_latency"); len(got) != 0 {
		t.Errorf("transfer_latency recorded after closeErrQueue(): %v", got)
	}

	if err := c.Close(); err != nil {
		t.Fatalf("Close() failed: %v", err)
	}
}

// TestCloseDiscardsPendingTracedBuffers verifies that Close discards traced
// buffers whose timestamps were not received.
func (s) TestCloseDiscardsPendingTracedBuffers(t *testing.T) {
	overrideLatencyPeriod(t, 1)
	c, _, _ := newLatencyConn(t)
	c.addTracedBuffer(1<<30, 1<<30, "1024")
	if err := c.Close(); err != nil {
		t.Fatalf("Close() failed: %v", err)
	}
	c.errQueueMu.Lock()
	closed, remaining := c.errQueueClosed, len(c.tracedBuffers)
	c.errQueueMu.Unlock()
	if !closed || remaining != 0 {
		t.Errorf("After Close(): errQueueClosed = %v, traced buffers = %d, want true, 0", closed, remaining)
	}
}

// TestWrapConn_LatencyDisabledByPeriod verifies that per-write latency metrics
// are disabled if LatencyRecordPeriod is not positive.
func (s) TestWrapConn_LatencyDisabledByPeriod(t *testing.T) {
	overrideLatencyPeriod(t, 0)
	client, _ := newTCPConnPair(t)
	rec := newFilteringRecorder("grpc.tcp.sender_latency", "grpc.tcp.transfer_latency")
	if got := WrapConn(client, rec); got != net.Conn(client) {
		got.Close()
		t.Fatalf("WrapConn() with LatencyRecordPeriod = 0 and only latency metrics enabled returned %T, want the original conn", got)
	}
}

// readResult is the result of a read performed in a separate goroutine.
type readResult struct {
	data []byte
	err  error
}

// TestSampledWrites_FullSendBufWithBlockedReader verifies that reads blocked
// on a connection keep working while sampled writes fill a small send buffer.
//
// In that state the socket is neither readable nor writable, but timestamps
// are queued on the error queue, so epoll reports EPOLLERR alone. The Go
// runtime poller treats an EPOLLERR-only event as an error, which surfaces as
// a "not pollable" error from blocked Read/Write calls. This test checks that
// neither the blocked reader nor the writer observe such an error.
func (s) TestSampledWrites_FullSendBufWithBlockedReader(t *testing.T) {
	tests := []struct {
		name string
		read func(c *Conn) readResult
	}{
		{
			name: "Read",
			read: func(c *Conn) readResult {
				buf := make([]byte, 16)
				n, err := c.Read(buf)
				return readResult{data: buf[:n], err: err}
			},
		},
		{
			name: "ReadOnReady",
			read: func(c *Conn) readResult {
				pool := mem.DefaultBufferPool()
				buf, n, err := c.ReadOnReady(16, pool)
				var data []byte
				if n > 0 {
					data = append(data, (*buf)[:n]...)
					pool.Put(buf)
				}
				return readResult{data: data, err: err}
			},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			overrideLatencyPeriod(t, 1)
			var recoveries atomic.Int32
			origHook := notPollableRecoveryHook
			notPollableRecoveryHook = func() { recoveries.Add(1) }
			defer func() {
				notPollableRecoveryHook = origHook
				t.Logf("not pollable recoveries: %d", recoveries.Load())
			}()
			ctx, cancel := context.WithTimeout(context.Background(), defaultTestTimeout)
			defer cancel()

			client, server := newTCPConnPair(t)
			if err := client.SetWriteBuffer(4096); err != nil {
				t.Fatalf("SetWriteBuffer() failed: %v", err)
			}
			// The server receive buffer is left at its default size: with a
			// tiny receive buffer and the 64KiB MSS of the loopback
			// interface, transfers stall on the receive window even
			// without timestamping. The server does not read until the
			// send buffer is full, so the client still ends up with a full
			// send buffer and nothing to read.
			rec := newFilteringRecorder(latencyAndWriteMetricNames...)
			c, ok := WrapConn(client, rec).(*Conn)
			if !ok {
				t.Fatalf("WrapConn() did not return a *Conn")
			}
			// Deferred calls run in reverse order: the connection is closed
			// first, which unblocks the reader and writer goroutines, then
			// they are waited for, and only then is the hook restored.
			var wg sync.WaitGroup
			defer wg.Wait()
			defer c.Close()
			if !c.enableWriteLatencyMetrics {
				t.Skip("SO_TIMESTAMPING is not supported in this environment")
			}

			// A reader blocked until the server sends data.
			readCh := make(chan readResult, 1)
			wg.Add(1)
			go func() {
				defer wg.Done()
				readCh <- test.read(c)
			}()

			// Large sampled writes, which fill the send buffer since the
			// server does not read yet.
			const numWrites = 4
			const writeLen = 256 * 1024
			writeErrCh := make(chan error, 1)
			wg.Add(1)
			go func() {
				defer wg.Done()
				for i := 0; i < numWrites; i++ {
					if _, err := c.Write(make([]byte, writeLen)); err != nil {
						writeErrCh <- err
						return
					}
				}
				writeErrCh <- nil
			}()

			// Wait for the send queue to hold data, i.e. for the writer to be
			// blocked on a full send buffer with sampled writes pending.
			for ; ctx.Err() == nil; <-time.After(time.Millisecond) {
				if c.numTracedBuffers.Load() > 0 && sendQueueLen(t, client) > 0 {
					break
				}
			}
			if ctx.Err() != nil {
				t.Fatalf("Timeout waiting for the send buffer to fill")
			}

			// Leave time for EPOLLERR to be reported while the socket is
			// neither readable nor writable. Neither the reader nor the
			// writer may return.
			select {
			case res := <-readCh:
				t.Fatalf("Blocked %s returned before the server sent data: %q, %v", test.name, res.data, res.err)
			case err := <-writeErrCh:
				t.Fatalf("Write returned before the server read data (err: %v)", err)
			case <-time.After(50 * time.Millisecond):
			}

			// The server reads slowly, in small chunks, until all the data
			// is received.
			buf := make([]byte, 1024)
			for total := 0; total < numWrites*writeLen; {
				n, err := server.Read(buf)
				if err != nil {
					t.Fatalf("server.Read() failed after %d bytes: %v", total, err)
				}
				total += n
			}
			select {
			case err := <-writeErrCh:
				if err != nil {
					t.Fatalf("Write() failed: %v", err)
				}
			case <-ctx.Done():
				t.Fatalf("Timeout waiting for writes to complete")
			}

			// The server finally sends a byte, which the blocked reader must
			// receive, then closes.
			if _, err := server.Write([]byte("x")); err != nil {
				t.Fatalf("server.Write() failed: %v", err)
			}
			var res readResult
			select {
			case res = <-readCh:
			case <-ctx.Done():
				t.Fatalf("Timeout waiting for the blocked %s to return", test.name)
			}
			if res.err != nil {
				t.Fatalf("Blocked %s failed: %v (an EPOLLERR-only wakeup surfaces as \"not pollable\")", test.name, res.err)
			}
			if string(res.data) != "x" {
				t.Fatalf("Blocked %s read %q, want %q", test.name, res.data, "x")
			}
			// Whether the blocked read was woken up by an EPOLLERR-only event
			// depends on scheduling (sendmsg drains the error queue on
			// EAGAIN), so the number of recoveries is only logged. The
			// recovery path is deterministically covered by
			// TestNotPollableRecovery.
			server.Close()

			// The latencies of the sampled writes are eventually recorded.
			waitForTransferLatencies(ctx, t, c, rec, numWrites)
		})
	}
}

// sendQueueLen returns the number of bytes in the send queue of conn that were
// not acknowledged yet.
func sendQueueLen(t *testing.T, conn *net.TCPConn) int {
	t.Helper()
	raw, err := conn.SyscallConn()
	if err != nil {
		t.Fatalf("SyscallConn() failed: %v", err)
	}
	var n int
	var ioctlErr error
	if err := raw.Control(func(fd uintptr) {
		n, ioctlErr = unix.IoctlGetInt(int(fd), unix.SIOCOUTQ)
	}); err != nil {
		t.Fatalf("Control() failed: %v", err)
	}
	if ioctlErr != nil {
		t.Fatalf("ioctl(SIOCOUTQ) failed: %v", ioctlErr)
	}
	return n
}

// TestNotPollableCanary verifies the Go runtime behavior that
// recoverFromNotPollable works around, on a raw *net.TCPConn without any
// wrapper: a Read blocked on a socket whose error queue holds timestamps, and
// which is neither readable nor writable, fails with a "not pollable" error.
//
// This test is expected to fail if a future Go release changes that behavior,
// e.g. if runtime/netpoll_epoll.go stops treating EPOLLERR-only events as
// errors for reads, or if the "not pollable" error message changes. In that
// case, recoverFromNotPollable and isNotPollable in errqueue_linux.go must be
// revisited (and possibly removed) accordingly.
func (s) TestNotPollableCanary(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), defaultTestTimeout)
	defer cancel()

	// The peer never reads nor writes.
	client, _ := newTCPConnPair(t)
	if err := client.SetWriteBuffer(4096); err != nil {
		t.Fatalf("SetWriteBuffer() failed: %v", err)
	}
	raw, err := client.SyscallConn()
	if err != nil {
		t.Fatalf("SyscallConn() failed: %v", err)
	}
	if err := enableTimestamping(raw); err != nil {
		t.Skipf("SO_TIMESTAMPING is not supported in this environment: %v", err)
	}

	// Deferred calls run in reverse order: the connection is closed first,
	// which unblocks the reader, then the reader is waited for.
	var wg sync.WaitGroup
	defer wg.Wait()
	defer client.Close()

	readCh := make(chan error, 1)
	wg.Add(1)
	go func() {
		defer wg.Done()
		_, err := client.Read(make([]byte, 16))
		readCh <- err
	}()

	fill := func() { fillSendBufWithTimestamps(raw) }

	const canaryMsg = "If a Go release changed how the runtime poller handles EPOLLERR-only events " +
		"(runtime/netpoll_epoll.go) or the \"not pollable\" error message (internal/poll.ErrNotPollable), " +
		"recoverFromNotPollable and isNotPollable in errqueue_linux.go must be updated"
	var readErr error
	for done := false; !done; {
		fill()
		select {
		case readErr = <-readCh:
			done = true
		case <-time.After(time.Millisecond):
		case <-ctx.Done():
			t.Fatalf("Read() on a socket with a full send buffer and timestamps in its error queue is still blocked, want a \"not pollable\" error.\n%s.", canaryMsg)
		}
	}
	if readErr == nil {
		t.Fatalf("Read() succeeded, want a \"not pollable\" error.\n%s.", canaryMsg)
	}
	if !isNotPollable(readErr) {
		t.Fatalf("Read() failed with %v, want an error for which isNotPollable() is true.\n%s.", readErr, canaryMsg)
	}
}

// fillSendBufWithTimestamps writes timestamped chunks directly to the socket of
// raw, bypassing any wrapper, until its send buffer is full. Each chunk queues
// timestamps on the error queue, which makes epoll report EPOLLERR for the
// socket.
func fillSendBufWithTimestamps(raw syscall.RawConn) {
	chunk := make([]byte, 1024)
	raw.Control(func(fd uintptr) {
		for {
			_, err := syscall.SendmsgN(int(fd), chunk, cmsgSchedSndAck, nil, syscall.MSG_DONTWAIT)
			if err == syscall.EINTR {
				continue
			}
			if err != nil {
				// EAGAIN: the send buffer is full.
				return
			}
		}
	})
}

// overrideNotPollableRecoveryHook replaces notPollableRecoveryHook for the
// duration of the test with a hook counting its calls.
func overrideNotPollableRecoveryHook(t *testing.T) *atomic.Int32 {
	t.Helper()
	var calls atomic.Int32
	orig := notPollableRecoveryHook
	notPollableRecoveryHook = func() { calls.Add(1) }
	t.Cleanup(func() { notPollableRecoveryHook = orig })
	return &calls
}

// TestNotPollableRecovery deterministically verifies that Read and
// ReadOnReady on a wrapped connection transparently recover from the "not
// pollable" errors that TestNotPollableCanary shows the Go runtime returns.
func (s) TestNotPollableRecovery(t *testing.T) {
	tests := []struct {
		name string
		read func(c *Conn) readResult
	}{
		{
			name: "Read",
			read: func(c *Conn) readResult {
				buf := make([]byte, 16)
				n, err := c.Read(buf)
				return readResult{data: buf[:n], err: err}
			},
		},
		{
			name: "ReadOnReady",
			read: func(c *Conn) readResult {
				pool := mem.DefaultBufferPool()
				buf, n, err := c.ReadOnReady(16, pool)
				var data []byte
				if n > 0 {
					data = append(data, (*buf)[:n]...)
					pool.Put(buf)
				}
				return readResult{data: data, err: err}
			},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			// Registered first so that it is restored last, after the
			// connections are closed and the reader has exited.
			recoveries := overrideNotPollableRecoveryHook(t)
			ctx, cancel := context.WithTimeout(context.Background(), defaultTestTimeout)
			defer cancel()

			client, server := newTCPConnPair(t)
			if err := client.SetWriteBuffer(4096); err != nil {
				t.Fatalf("SetWriteBuffer() failed: %v", err)
			}
			rec := newFilteringRecorder(latencyAndWriteMetricNames...)
			c, ok := WrapConn(client, rec).(*Conn)
			if !ok {
				t.Fatalf("WrapConn() did not return a *Conn")
			}
			// Deferred calls run in reverse order: the connection is closed
			// first, which unblocks the reader, then the reader is waited
			// for.
			var wg sync.WaitGroup
			defer wg.Wait()
			defer c.Close()
			if !c.enableWriteLatencyMetrics {
				t.Skip("SO_TIMESTAMPING is not supported in this environment")
			}
			raw, err := client.SyscallConn()
			if err != nil {
				t.Fatalf("SyscallConn() failed: %v", err)
			}

			readCh := make(chan readResult, 1)
			wg.Add(1)
			go func() {
				defer wg.Done()
				readCh <- test.read(c)
			}()

			// Keep the send buffer full of timestamped data until the
			// blocked read has hit, and recovered from, a "not pollable"
			// error at least once. The read must stay blocked meanwhile.
			for recoveries.Load() == 0 {
				fillSendBufWithTimestamps(raw)
				select {
				case res := <-readCh:
					t.Fatalf("Blocked %s returned before the server sent data: %q, %v", test.name, res.data, res.err)
				case <-time.After(time.Millisecond):
				case <-ctx.Done():
					t.Fatalf("Timeout waiting for the blocked %s to recover from a \"not pollable\" error (see TestNotPollableCanary)", test.name)
				}
			}

			// The server sends a byte, which the blocked read must receive.
			if _, err := server.Write([]byte("x")); err != nil {
				t.Fatalf("server.Write() failed: %v", err)
			}
			var res readResult
			select {
			case res = <-readCh:
			case <-ctx.Done():
				t.Fatalf("Timeout waiting for the blocked %s to return", test.name)
			}
			if res.err != nil || string(res.data) != "x" {
				t.Fatalf("Blocked %s = %q, %v, want %q, nil", test.name, res.data, res.err, "x")
			}
			t.Logf("not pollable recoveries: %d", recoveries.Load())
		})
	}
}
