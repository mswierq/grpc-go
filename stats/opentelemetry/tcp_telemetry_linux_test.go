//go:build linux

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

package opentelemetry_test

import (
	"context"
	"fmt"
	"io"
	"maps"
	"net"
	"net/netip"
	"slices"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/google/go-cmp/cmp"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"
	estats "google.golang.org/grpc/experimental/stats"
	"google.golang.org/grpc/internal/stubserver"
	"google.golang.org/grpc/internal/transport/tcptelemetry"
	testgrpc "google.golang.org/grpc/interop/grpc_testing"
	testpb "google.golang.org/grpc/interop/grpc_testing"
	"google.golang.org/grpc/stats/opentelemetry"
	"google.golang.org/grpc/testdata"
)

// tcpMetricNames are the names of all the TCP telemetry metrics of gRFC A80.
var tcpMetricNames = []string{
	"grpc.tcp.min_rtt",
	"grpc.tcp.delivery_rate",
	"grpc.tcp.packets_sent",
	"grpc.tcp.packets_retransmitted",
	"grpc.tcp.packets_spurious_retransmitted",
	"grpc.tcp.recurring_retransmits",
	"grpc.tcp.bytes_sent",
	"grpc.tcp.bytes_retransmitted",
	"grpc.tcp.connections_created",
	"grpc.tcp.connection_count",
	"grpc.tcp.syscall_writes",
	"grpc.tcp.write_size",
	"grpc.tcp.syscall_reads",
	"grpc.tcp.read_size",
	"grpc.tcp.sender_latency",
	"grpc.tcp.transfer_latency",
}

// tcpAddrLabels are the optional address labels of the TCP telemetry metrics.
var tcpAddrLabels = []string{
	"network.local.address",
	"network.local.port",
	"network.peer.address",
	"network.peer.port",
}

// validTransferSizes are the possible values of the grpc.transfer_size label.
var validTransferSizes = []string{"1024", "8192", "65536", "262144", "2097152"}

// tcpTelemetryOptions returns OpenTelemetry options enabling all the TCP
// telemetry metrics and their optional address labels, along with the reader
// collecting the metrics.
func tcpTelemetryOptions() (opentelemetry.Options, *metric.ManualReader) {
	reader := metric.NewManualReader()
	return opentelemetry.Options{
		MetricsOptions: opentelemetry.MetricsOptions{
			MeterProvider:  metric.NewMeterProvider(metric.WithReader(reader)),
			Metrics:        opentelemetry.DefaultMetrics().Add(tcpMetricNames...),
			OptionalLabels: tcpAddrLabels,
		},
	}, reader
}

// tlsCreds returns matching server and client TLS credentials.
func tlsCreds(t *testing.T) (server, client credentials.TransportCredentials) {
	t.Helper()
	server, err := credentials.NewServerTLSFromFile(testdata.Path("x509/server1_cert.pem"), testdata.Path("x509/server1_key.pem"))
	if err != nil {
		t.Fatalf("credentials.NewServerTLSFromFile() failed: %v", err)
	}
	client, err = credentials.NewClientTLSFromFile(testdata.Path("x509/server_ca_cert.pem"), "x.test.example.com")
	if err != nil {
		t.Fatalf("credentials.NewClientTLSFromFile() failed: %v", err)
	}
	return server, client
}

// overrideTCPTelemetryPeriods makes the TCP telemetry sample every write and
// collect per-connection metrics every few milliseconds, for the duration of
// the test.
func overrideTCPTelemetryPeriods(t *testing.T) {
	origPeriod, origInterval := tcptelemetry.LatencyRecordPeriod, tcptelemetry.ConnectionMetricsRecordInterval
	tcptelemetry.LatencyRecordPeriod = 1
	tcptelemetry.ConnectionMetricsRecordInterval = 5 * time.Millisecond
	t.Cleanup(func() {
		tcptelemetry.LatencyRecordPeriod = origPeriod
		tcptelemetry.ConnectionMetricsRecordInterval = origInterval
	})
}

// newEchoStubServer returns a stub server whose unary handler returns a
// payload of the requested size and whose full duplex handler echoes
// payloads.
func newEchoStubServer() *stubserver.StubServer {
	return &stubserver.StubServer{
		UnaryCallF: func(_ context.Context, in *testpb.SimpleRequest) (*testpb.SimpleResponse, error) {
			return &testpb.SimpleResponse{Payload: &testpb.Payload{Body: make([]byte, in.GetResponseSize())}}, nil
		},
		FullDuplexCallF: func(stream testgrpc.TestService_FullDuplexCallServer) error {
			for {
				in, err := stream.Recv()
				if err == io.EOF {
					return nil
				}
				if err != nil {
					return err
				}
				if err := stream.Send(&testpb.StreamingOutputCallResponse{Payload: in.GetPayload()}); err != nil {
					return err
				}
			}
		},
	}
}

// runTCPTelemetryRPCs performs unary and streaming RPCs with small (< 1KiB)
// and large (>= 8KiB) payloads.
func runTCPTelemetryRPCs(ctx context.Context, t *testing.T, client testgrpc.TestServiceClient) {
	t.Helper()
	sizes := []int{100, 100 * 1024}
	for _, size := range sizes {
		resp, err := client.UnaryCall(ctx, &testpb.SimpleRequest{
			Payload:      &testpb.Payload{Body: make([]byte, size)},
			ResponseSize: int32(size),
		})
		if err != nil {
			t.Fatalf("UnaryCall(%d bytes) failed: %v", size, err)
		}
		if got := len(resp.GetPayload().GetBody()); got != size {
			t.Fatalf("UnaryCall(%d bytes) returned %d bytes", size, got)
		}
	}

	stream, err := client.FullDuplexCall(ctx)
	if err != nil {
		t.Fatalf("FullDuplexCall() failed: %v", err)
	}
	for _, size := range sizes {
		if err := stream.Send(&testpb.StreamingOutputCallRequest{Payload: &testpb.Payload{Body: make([]byte, size)}}); err != nil {
			t.Fatalf("stream.Send(%d bytes) failed: %v", size, err)
		}
		resp, err := stream.Recv()
		if err != nil {
			t.Fatalf("stream.Recv() failed: %v", err)
		}
		if got := len(resp.GetPayload().GetBody()); got != size {
			t.Fatalf("stream.Recv() returned %d bytes, want %d", got, size)
		}
	}
	if err := stream.CloseSend(); err != nil {
		t.Fatalf("stream.CloseSend() failed: %v", err)
	}
	if _, err := stream.Recv(); err != io.EOF {
		t.Fatalf("stream.Recv() = %v, want io.EOF", err)
	}
}

// dataPoint is a data point of an int64 sum or float64 histogram metric.
type dataPoint struct {
	attrs map[string]string
	// value is the value of a sum data point.
	value int64
	// count, sum and bounds are set for histogram data points.
	count  uint64
	sum    float64
	bounds []float64
}

func attrMap(s attribute.Set) map[string]string {
	m := make(map[string]string)
	for _, kv := range s.ToSlice() {
		m[string(kv.Key)] = kv.Value.AsString()
	}
	return m
}

// dataPoints returns the data points of m, which must be an int64 sum or a
// float64 histogram.
func dataPoints(t *testing.T, m metricdata.Metrics) []dataPoint {
	t.Helper()
	var dps []dataPoint
	switch data := m.Data.(type) {
	case metricdata.Sum[int64]:
		for _, dp := range data.DataPoints {
			dps = append(dps, dataPoint{attrs: attrMap(dp.Attributes), value: dp.Value})
		}
	case metricdata.Histogram[float64]:
		for _, dp := range data.DataPoints {
			dps = append(dps, dataPoint{attrs: attrMap(dp.Attributes), count: dp.Count, sum: dp.Sum, bounds: dp.Bounds})
		}
	default:
		t.Fatalf("Metric %q has unexpected data type %T", m.Name, m.Data)
	}
	return dps
}

// metricTotals returns the sum of the values (for sums) and of the counts and
// sums (for histograms) of the data points of the named metric in metrics.
func metricTotals(t *testing.T, metrics map[string]metricdata.Metrics, name string) (value int64, count uint64, sum float64) {
	t.Helper()
	m, ok := metrics[name]
	if !ok {
		return 0, 0, 0
	}
	for _, dp := range dataPoints(t, m) {
		value += dp.value
		count += dp.count
		sum += dp.sum
	}
	return value, count, sum
}

// transferSizes returns the values of the grpc.transfer_size label of the
// grpc.tcp.transfer_latency data points with a non-zero count.
func transferSizes(t *testing.T, metrics map[string]metricdata.Metrics) []string {
	t.Helper()
	m, ok := metrics["grpc.tcp.transfer_latency"]
	if !ok {
		return nil
	}
	var sizes []string
	for _, dp := range dataPoints(t, m) {
		if dp.count > 0 && !slices.Contains(sizes, dp.attrs["grpc.transfer_size"]) {
			sizes = append(sizes, dp.attrs["grpc.transfer_size"])
		}
	}
	slices.Sort(sizes)
	return sizes
}

// missingTCPMetrics returns descriptions of the expected TCP telemetry metrics
// of an active connection that are not yet present in metrics.
func missingTCPMetrics(t *testing.T, metrics map[string]metricdata.Metrics) []string {
	t.Helper()
	var missing []string
	for _, name := range []string{"grpc.tcp.connections_created", "grpc.tcp.connection_count", "grpc.tcp.syscall_writes", "grpc.tcp.syscall_reads", "grpc.tcp.packets_sent", "grpc.tcp.bytes_sent"} {
		if v, _, _ := metricTotals(t, metrics, name); v < 1 {
			missing = append(missing, fmt.Sprintf("%s = %d, want >= 1", name, v))
		}
	}
	for _, name := range []string{"grpc.tcp.write_size", "grpc.tcp.read_size", "grpc.tcp.min_rtt", "grpc.tcp.sender_latency", "grpc.tcp.transfer_latency"} {
		if _, c, _ := metricTotals(t, metrics, name); c == 0 {
			missing = append(missing, fmt.Sprintf("%s has no recorded value", name))
		}
	}
	for _, name := range []string{"grpc.tcp.write_size", "grpc.tcp.read_size"} {
		if _, _, s := metricTotals(t, metrics, name); s <= 0 {
			missing = append(missing, fmt.Sprintf("%s sum = %v, want > 0", name, s))
		}
	}
	sizes := transferSizes(t, metrics)
	for _, want := range []string{"1024", "8192"} {
		if !slices.Contains(sizes, want) {
			missing = append(missing, fmt.Sprintf("grpc.tcp.transfer_latency with grpc.transfer_size %q (got %v)", want, sizes))
		}
	}
	return missing
}

// waitForMetrics polls reader until cond returns no problem, and returns the
// last collected metrics.
func waitForMetrics(ctx context.Context, t *testing.T, side string, reader *metric.ManualReader, cond func(map[string]metricdata.Metrics) []string) map[string]metricdata.Metrics {
	t.Helper()
	var problems []string
	for ; ctx.Err() == nil; <-time.After(5 * time.Millisecond) {
		metrics := metricsDataFromReader(ctx, reader)
		if problems = cond(metrics); len(problems) == 0 {
			return metrics
		}
	}
	t.Fatalf("Timeout waiting for %s metrics: %v", side, problems)
	return nil
}

// endpoint is the address labels of a connection.
type endpoint struct {
	localAddr, localPort, peerAddr, peerPort string
}

// verifyTCPMetricLabels verifies that all the data points of the TCP telemetry
// metrics in metrics have valid address labels describing a single connection,
// and returns that connection's endpoint.
func verifyTCPMetricLabels(t *testing.T, side string, metrics map[string]metricdata.Metrics) endpoint {
	t.Helper()
	var ep *endpoint
	for _, name := range tcpMetricNames {
		m, ok := metrics[name]
		if !ok {
			continue
		}
		for _, dp := range dataPoints(t, m) {
			got := endpoint{
				localAddr: dp.attrs["network.local.address"],
				localPort: dp.attrs["network.local.port"],
				peerAddr:  dp.attrs["network.peer.address"],
				peerPort:  dp.attrs["network.peer.port"],
			}
			for _, a := range []string{got.localAddr, got.peerAddr} {
				if ip, err := netip.ParseAddr(a); err != nil || !ip.IsLoopback() {
					t.Errorf("%s metric %q has address label %q, want a loopback IP address", side, name, a)
				}
			}
			for _, p := range []string{got.localPort, got.peerPort} {
				if port, err := strconv.Atoi(p); err != nil || port <= 0 || port > 65535 {
					t.Errorf("%s metric %q has port label %q, want a valid port", side, name, p)
				}
			}
			if ep == nil {
				ep = &got
			} else if got != *ep {
				t.Errorf("%s metric %q has address labels %+v, want %+v (single connection)", side, name, got, *ep)
			}

			wantKeys := len(tcpAddrLabels)
			if name == "grpc.tcp.transfer_latency" {
				wantKeys++
				if size := dp.attrs["grpc.transfer_size"]; !slices.Contains(validTransferSizes, size) {
					t.Errorf("%s metric %q has grpc.transfer_size %q, want one of %v", side, name, size, validTransferSizes)
				}
			}
			if len(dp.attrs) != wantKeys {
				t.Errorf("%s metric %q has attributes %v, want %d attributes", side, name, dp.attrs, wantKeys)
			}

			if desc := estats.DescriptorForMetric(name); desc.Type == estats.MetricTypeFloatHisto {
				if !cmp.Equal(dp.bounds, desc.Bounds) {
					t.Errorf("%s metric %q has bounds %v, want the descriptor bounds %v", side, name, dp.bounds, desc.Bounds)
				}
			}
		}
	}
	if ep == nil {
		t.Fatalf("No %s TCP telemetry metric recorded", side)
	}
	return *ep
}

// TestTCPTelemetry_DisabledByDefault verifies that no TCP telemetry metric is
// emitted with the default OpenTelemetry metrics.
func (s) TestTCPTelemetry_DisabledByDefault(t *testing.T) {
	// Make all the metric categories record promptly, so that any of them
	// would be emitted if it were wrongly enabled by default.
	overrideTCPTelemetryPeriods(t)
	ctx, cancel := context.WithTimeout(context.Background(), defaultTestTimeout)
	defer cancel()

	reader := metric.NewManualReader()
	otelOptions := opentelemetry.Options{
		MetricsOptions: opentelemetry.MetricsOptions{
			MeterProvider:  metric.NewMeterProvider(metric.WithReader(reader)),
			Metrics:        opentelemetry.DefaultMetrics(),
			OptionalLabels: tcpAddrLabels,
		},
	}
	ss := newEchoStubServer()
	if err := ss.Start([]grpc.ServerOption{opentelemetry.ServerOption(otelOptions)}, opentelemetry.DialOption(otelOptions)); err != nil {
		t.Fatalf("Error starting stub server: %v", err)
	}
	runTCPTelemetryRPCs(ctx, t, ss.Client)
	ss.Stop()

	metrics := metricsDataFromReader(ctx, reader)
	if _, ok := metrics["grpc.client.attempt.started"]; !ok {
		t.Fatalf("Default metric grpc.client.attempt.started not emitted; got metrics %v", slices.Sorted(maps.Keys(metrics)))
	}
	for _, name := range tcpMetricNames {
		if _, ok := metrics[name]; ok {
			t.Errorf("Metric %q emitted without being enabled", name)
		}
	}
}

// TestTCPTelemetry verifies the TCP telemetry metrics emitted by the client
// and the server for insecure and TLS connections.
func (s) TestTCPTelemetry(t *testing.T) {
	serverTLS, clientTLS := tlsCreds(t)
	tests := []struct {
		name  string
		sopts []grpc.ServerOption
		dopts []grpc.DialOption
	}{
		{
			name:  "insecure",
			dopts: []grpc.DialOption{grpc.WithTransportCredentials(insecure.NewCredentials())},
		},
		{
			name:  "tls",
			sopts: []grpc.ServerOption{grpc.Creds(serverTLS)},
			dopts: []grpc.DialOption{grpc.WithTransportCredentials(clientTLS)},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			overrideTCPTelemetryPeriods(t)
			ctx, cancel := context.WithTimeout(context.Background(), defaultTestTimeout)
			defer cancel()

			serverOptions, serverReader := tcpTelemetryOptions()
			clientOptions, clientReader := tcpTelemetryOptions()
			ss := newEchoStubServer()
			sopts := append([]grpc.ServerOption{opentelemetry.ServerOption(serverOptions)}, test.sopts...)
			dopts := append([]grpc.DialOption{opentelemetry.DialOption(clientOptions)}, test.dopts...)
			if err := ss.Start(sopts, dopts...); err != nil {
				t.Fatalf("Error starting stub server: %v", err)
			}
			stop := sync.OnceFunc(ss.Stop)
			defer stop()

			runTCPTelemetryRPCs(ctx, t, ss.Client)

			cond := func(m map[string]metricdata.Metrics) []string { return missingTCPMetrics(t, m) }
			clientMetrics := waitForMetrics(ctx, t, "client", clientReader, cond)
			serverMetrics := waitForMetrics(ctx, t, "server", serverReader, cond)

			// A single connection is active on each side.
			for side, metrics := range map[string]map[string]metricdata.Metrics{"client": clientMetrics, "server": serverMetrics} {
				if v, _, _ := metricTotals(t, metrics, "grpc.tcp.connection_count"); v != 1 {
					t.Errorf("%s grpc.tcp.connection_count = %d while connected, want 1", side, v)
				}
				if v, _, _ := metricTotals(t, metrics, "grpc.tcp.connections_created"); v != 1 {
					t.Errorf("%s grpc.tcp.connections_created = %d, want 1", side, v)
				}
			}

			// The client and server metrics describe both ends of the same
			// connection.
			clientEP := verifyTCPMetricLabels(t, "client", clientMetrics)
			serverEP := verifyTCPMetricLabels(t, "server", serverMetrics)
			if clientEP.localAddr != serverEP.peerAddr || clientEP.localPort != serverEP.peerPort {
				t.Errorf("Client local endpoint %s:%s does not match server peer endpoint %s:%s", clientEP.localAddr, clientEP.localPort, serverEP.peerAddr, serverEP.peerPort)
			}
			if clientEP.peerAddr != serverEP.localAddr || clientEP.peerPort != serverEP.localPort {
				t.Errorf("Client peer endpoint %s:%s does not match server local endpoint %s:%s", clientEP.peerAddr, clientEP.peerPort, serverEP.localAddr, serverEP.localPort)
			}
			if _, port, err := net.SplitHostPort(ss.Address); err != nil || port != clientEP.peerPort {
				t.Errorf("Client peer port = %q, want the server port of %q", clientEP.peerPort, ss.Address)
			}

			// Closing the client and stopping the server closes the
			// connections.
			stop()
			noActiveConn := func(m map[string]metricdata.Metrics) []string {
				if v, _, _ := metricTotals(t, m, "grpc.tcp.connection_count"); v != 0 {
					return []string{fmt.Sprintf("grpc.tcp.connection_count = %d, want 0", v)}
				}
				return nil
			}
			waitForMetrics(ctx, t, "client", clientReader, noActiveConn)
			waitForMetrics(ctx, t, "server", serverReader, noActiveConn)
		})
	}
}

// TestTCPTelemetry_HandshakeFailure verifies that connections whose
// handshake fails are closed, i.e. that grpc.tcp.connection_count returns to
// zero on both sides.
func (s) TestTCPTelemetry_HandshakeFailure(t *testing.T) {
	serverTLS, clientTLS := tlsCreds(t)
	tests := []struct {
		name        string
		sopts       []grpc.ServerOption
		clientCreds credentials.TransportCredentials
	}{
		{
			name:        "tls_server_insecure_client",
			sopts:       []grpc.ServerOption{grpc.Creds(serverTLS)},
			clientCreds: insecure.NewCredentials(),
		},
		{
			name:        "insecure_server_tls_client",
			clientCreds: clientTLS,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			overrideTCPTelemetryPeriods(t)
			ctx, cancel := context.WithTimeout(context.Background(), defaultTestTimeout)
			defer cancel()

			serverOptions, serverReader := tcpTelemetryOptions()
			clientOptions, clientReader := tcpTelemetryOptions()
			ss := newEchoStubServer()
			if err := ss.StartServer(append([]grpc.ServerOption{opentelemetry.ServerOption(serverOptions)}, test.sopts...)...); err != nil {
				t.Fatalf("Error starting stub server: %v", err)
			}
			stopServer := sync.OnceFunc(ss.Stop)
			defer stopServer()

			cc, err := grpc.NewClient("passthrough:///"+ss.Address, opentelemetry.DialOption(clientOptions), grpc.WithTransportCredentials(test.clientCreds))
			if err != nil {
				t.Fatalf("grpc.NewClient() failed: %v", err)
			}
			closeClient := sync.OnceFunc(func() { cc.Close() })
			defer closeClient()
			cc.Connect()

			// Wait for at least one connection attempt on each side.
			created := func(m map[string]metricdata.Metrics) []string {
				if v, _, _ := metricTotals(t, m, "grpc.tcp.connections_created"); v < 1 {
					return []string{fmt.Sprintf("grpc.tcp.connections_created = %d, want >= 1", v)}
				}
				return nil
			}
			waitForMetrics(ctx, t, "client", clientReader, created)
			waitForMetrics(ctx, t, "server", serverReader, created)

			// The handshake failed, so no RPC can succeed.
			sCtx, sCancel := context.WithTimeout(ctx, 50*time.Millisecond)
			defer sCancel()
			if _, err := testgrpc.NewTestServiceClient(cc).UnaryCall(sCtx, &testpb.SimpleRequest{}); err == nil {
				t.Fatalf("UnaryCall() succeeded despite mismatched credentials")
			}

			// All the connections, including those whose handshake failed,
			// must be closed once the client and the server are shut down.
			noActiveConn := func(m map[string]metricdata.Metrics) []string {
				if v, _, _ := metricTotals(t, m, "grpc.tcp.connection_count"); v != 0 {
					return []string{fmt.Sprintf("grpc.tcp.connection_count = %d, want 0", v)}
				}
				return nil
			}
			closeClient()
			stopServer()
			waitForMetrics(ctx, t, "client", clientReader, noActiveConn)
			waitForMetrics(ctx, t, "server", serverReader, noActiveConn)
		})
	}
}
