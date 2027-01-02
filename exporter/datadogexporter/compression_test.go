// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

//go:build !solaris && !freebsd

package datadogexporter

import (
	"bytes"
	"compress/gzip"
	"fmt"
	"io"
	"net/http"
	"sync"
	"testing"
	"time"

	"github.com/DataDog/agent-payload/v5/gogen"
	"github.com/DataDog/datadog-agent/comp/otelcol/otlp/testutil"
	"github.com/DataDog/datadog-agent/pkg/opentelemetry-mapping-go/inframetadata"
	"github.com/DataDog/datadog-agent/pkg/opentelemetry-mapping-go/otlp/attributes"
	"github.com/DataDog/datadog-agent/pkg/opentelemetry-mapping-go/otlp/attributes/source"
	traceconfig "github.com/DataDog/datadog-agent/pkg/trace/config"
	"github.com/DataDog/datadog-agent/pkg/util/quantile"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/collector/component/componenttest"
	"go.opentelemetry.io/collector/config/confignet"
	"go.opentelemetry.io/collector/exporter/exportertest"
	"go.opentelemetry.io/collector/pdata/ptrace"
	"go.uber.org/zap"

	"github.com/open-telemetry/opentelemetry-collector-contrib/exporter/datadogexporter/internal/metadata"
	"github.com/open-telemetry/opentelemetry-collector-contrib/exporter/datadogexporter/internal/metrics/sketches"
	datadogconfig "github.com/open-telemetry/opentelemetry-collector-contrib/pkg/datadog/config"
)

// The Datadog exporter MUST send every signal gzip-compressed. This is a single
// source of truth that guards against one signal silently diverging from the
// others (which is exactly how metric sketches once shipped uncompressed).
//
// Compression contract enforced here:
//
//	Signal              Path                          Compression  Set by
//	------------------  ----------------------------  -----------  -----------------------------------------------------
//	Metrics — series    native datadog-api client     gzip         clientutil.GZipSubmitMetricsOptionalParameters
//	Metrics — sketches  manual POST in pushSketches    gzip         clientutil.ProtobufHeaders + xcompression gzip writer
//	Traces              embedded trace agent          gzip         gzip.NewComponent() in newTraceAgent
//	Logs                embedded logs pipeline        gzip         compression_kind=gzip in agentcomponents
//
// APM stats use the same trace-agent gzip component as traces but only flow when
// the traces and metrics exporters are wired together through the internal stats
// channel (only the full collector does this), so they are guarded in
// integrationtest/integration_test.go rather than here.

// assertGzip fails unless the request advertised gzip and its body really is a
// non-empty gzip stream.
func assertGzip(t *testing.T, signal string, hdr http.Header, body []byte) {
	t.Helper()
	assert.Equalf(t, "gzip", hdr.Get("Content-Encoding"), "%s: Content-Encoding must be gzip", signal)
	zr, err := gzip.NewReader(bytes.NewReader(body))
	require.NoErrorf(t, err, "%s: body is not a valid gzip stream", signal)
	decoded, err := io.ReadAll(zr)
	require.NoErrorf(t, err, "%s: failed to gunzip body", signal)
	assert.NotEmptyf(t, decoded, "%s: decompressed body should not be empty", signal)
}

type capturedRequest struct {
	header http.Header
	body   []byte
}

// headerBodyRecorder records the headers and raw body of requests to a path.
// Unlike testutil.HTTPRequestRecorderWithChan (body only) it also captures
// headers, which the compression contract needs, and it synchronizes through a
// channel so it is safe for the asynchronous trace/log send paths.
type headerBodyRecorder struct {
	pattern string
	reqs    chan capturedRequest
}

func (rec *headerBodyRecorder) HandlerFunc() (string, http.HandlerFunc) {
	return rec.pattern, func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		select {
		case rec.reqs <- capturedRequest{header: r.Header.Clone(), body: body}:
		default:
		}
		w.WriteHeader(http.StatusAccepted)
	}
}

// TestSignalCompressionMetrics asserts that both metric payloads — series and
// sketches — are gzip-compressed by the native metrics client.
func TestSignalCompressionMetrics(t *testing.T) {
	seriesRec := &testutil.HTTPRequestRecorder{Pattern: testutil.MetricV2Endpoint}
	sketchRec := &testutil.HTTPRequestRecorder{Pattern: testutil.SketchesMetricEndpoint}
	server := testutil.DatadogServerMock(seriesRec.HandlerFunc, sketchRec.HandlerFunc)
	defer server.Close()

	var once sync.Once
	reporter, err := inframetadata.NewReporter(zap.NewNop(), newTestPusher(t), time.Second)
	require.NoError(t, err)
	attrsTranslator, err := attributes.NewTranslator(componenttest.NewNopTelemetrySettings())
	require.NoError(t, err)

	exp, err := newMetricsExporter(
		t.Context(),
		exportertest.NewNopSettings(metadata.Type),
		// Distributions mode turns the histogram in createTestMetrics into a
		// sketch, so this single push exercises both the series and the
		// sketches paths.
		newTestConfig(t, server.URL, nil, datadogconfig.HistogramModeDistributions),
		traceconfig.New(),
		&once,
		attrsTranslator,
		&testutil.MockSourceProvider{Src: source.Source{Kind: source.HostnameKind, Identifier: "test-host", SourceIdentifier: source.SourceIdentifier{Primary: "test-host"}}}, //nolint:staticcheck // SA1019: dual-write during Source.Identifier migration (datadog-agent#51116)
		reporter,
		nil,
		attributes.NewGatewayUsage(),
	)
	require.NoError(t, err)
	exp.getPushTime = func() uint64 { return 0 }

	require.NoError(t, exp.PushMetricsData(t.Context(), createTestMetrics(nil)))

	require.NotNil(t, seriesRec.ByteBody, "expected a series payload to be sent")
	assertGzip(t, "metrics series", seriesRec.Header, seriesRec.ByteBody)

	require.NotNil(t, sketchRec.ByteBody, "expected a sketches payload to be sent")
	assertGzip(t, "metrics sketches", sketchRec.Header, sketchRec.ByteBody)
}

// TestSignalCompressionTraces asserts that the trace payload is gzip-compressed
// by the embedded trace agent.
func TestSignalCompressionTraces(t *testing.T) {
	tracesRec := &headerBodyRecorder{pattern: testutil.TraceEndpoint, reqs: make(chan capturedRequest, 4)}
	server := testutil.DatadogServerMock(tracesRec.HandlerFunc)
	defer server.Close()

	cfg := &datadogconfig.Config{
		API:        datadogconfig.APIConfig{Key: "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"},
		TagsConfig: datadogconfig.TagsConfig{Hostname: "test-host"},
		Metrics:    datadogconfig.MetricsConfig{TCPAddrConfig: confignet.TCPAddrConfig{Endpoint: server.URL}},
		Traces:     datadogconfig.TracesExporterConfig{TCPAddrConfig: confignet.TCPAddrConfig{Endpoint: server.URL}},
	}
	cfg.Traces.SetFlushInterval(0.1)

	f := NewFactory()
	exp, err := f.CreateTraces(t.Context(), exportertest.NewNopSettings(metadata.Type), cfg)
	require.NoError(t, err)
	require.NoError(t, exp.ConsumeTraces(t.Context(), simpleTraces(nil, nil, ptrace.SpanKindInternal)))

	select {
	case req := <-tracesRec.reqs:
		assertGzip(t, "traces", req.header, req.body)
	case <-time.After(30 * time.Second):
		t.Fatal("timed out waiting for a trace request")
	}
}

// TestSignalCompressionLogs asserts that the logs payload is gzip-compressed by
// the embedded logs pipeline.
func TestSignalCompressionLogs(t *testing.T) {
	// Capture every request to the logs intake. The logs agent may send a
	// startup connectivity probe (empty/uncompressed) before the real batch, so
	// we record all requests and pick out the actual log payload below rather
	// than guessing which request is which.
	logsReqs := make(chan capturedRequest, 8)
	server := testutil.DatadogLogServerMock(func() (string, http.HandlerFunc) {
		return "/api/v2/logs", func(w http.ResponseWriter, r *http.Request) {
			body, _ := io.ReadAll(r.Body)
			select {
			case logsReqs <- capturedRequest{header: r.Header.Clone(), body: body}:
			default:
			}
			w.WriteHeader(http.StatusAccepted)
		}
	})
	defer server.Close()

	cfg := &datadogconfig.Config{
		API: datadogconfig.APIConfig{Key: "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"},
		Logs: datadogconfig.LogsConfig{
			TCPAddrConfig:    confignet.TCPAddrConfig{Endpoint: server.URL},
			UseCompression:   true,
			CompressionLevel: 6,
			BatchWait:        1,
		},
	}

	f := NewFactory()
	exp, err := f.CreateLogs(t.Context(), exportertest.NewNopSettings(metadata.Type), cfg)
	require.NoError(t, err)
	// The logs pipeline only sends once the exporter is started.
	require.NoError(t, exp.Start(t.Context(), componenttest.NewNopHost()))
	defer func() { assert.NoError(t, exp.Shutdown(t.Context())) }()

	require.NoError(t, exp.ConsumeLogs(t.Context(), testutil.GenerateLogsOneLogRecord()))

	// Drain requests until we see the real log batch: a non-empty, gzip-decodable
	// body. Empty or non-gzip startup probes are skipped.
	deadline := time.After(60 * time.Second)
	sawRequest := false
	for {
		select {
		case req := <-logsReqs:
			sawRequest = true
			zr, zerr := gzip.NewReader(bytes.NewReader(req.body))
			if zerr != nil {
				continue
			}
			decoded, rerr := io.ReadAll(zr)
			if rerr != nil || len(decoded) == 0 {
				continue
			}
			assert.Equal(t, "gzip", req.header.Get("Content-Encoding"), "logs payload must advertise gzip")
			return
		case <-deadline:
			if sawRequest {
				t.Fatal("received logs request(s) but none were a non-empty gzip payload — logs may not be compressed")
			}
			t.Fatal("timed out waiting for a logs request")
		}
	}
}

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(req *http.Request) (*http.Response, error) {
	return f(req)
}

func newTestMetricsExporterWithTransport(tb testing.TB, transport http.RoundTripper) *metricsExporter {
	tb.Helper()

	server := testutil.DatadogServerMock()
	defer server.Close()

	cfg := datadogconfig.CreateDefaultConfig().(*datadogconfig.Config)
	cfg.API.Key = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
	cfg.API.FailOnInvalidKey = true
	cfg.HostMetadata.Enabled = false
	cfg.TagsConfig = datadogconfig.TagsConfig{
		Hostname: "test-host",
	}
	cfg.Metrics = datadogconfig.MetricsConfig{
		TCPAddrConfig: confignet.TCPAddrConfig{
			Endpoint: server.URL,
		},
		HistConfig: datadogconfig.HistogramConfig{
			Mode: datadogconfig.HistogramModeDistributions,
		},
		DeltaTTL: 3600,
		SumConfig: datadogconfig.SumConfig{
			CumulativeMonotonicMode: datadogconfig.CumulativeMonotonicSumModeRawValue,
		},
	}

	var once sync.Once
	attrsTranslator, err := attributes.NewTranslator(componenttest.NewNopTelemetrySettings())
	require.NoError(tb, err)

	exp, err := newMetricsExporter(
		tb.Context(),
		exportertest.NewNopSettings(metadata.Type),
		cfg,
		traceconfig.New(),
		&once,
		attrsTranslator,
		&testutil.MockSourceProvider{Src: source.Source{Kind: source.HostnameKind, Identifier: "test-host", SourceIdentifier: source.SourceIdentifier{Primary: "test-host"}}}, //nolint:staticcheck // SA1019: dual-write during Source.Identifier migration (datadog-agent#51116)
		nil,
		nil,
		attributes.NewGatewayUsage(),
	)
	require.NoError(tb, err)

	exp.metricsAPI.Client.Cfg.HTTPClient = &http.Client{Transport: transport}
	return exp
}

func makeSketchSeriesList(prefix string, seriesCount, seed int) sketches.SketchSeriesList {
	qcfg := quantile.Default()
	sl := make(sketches.SketchSeriesList, seriesCount)
	for i := range seriesCount {
		s := &quantile.Sketch{}
		for j := range 25 {
			s.Insert(qcfg, float64(seed*100+i*10+j))
		}
		sl[i] = sketches.SketchSeries{
			Name: fmt.Sprintf("%s.metric.%d", prefix, i),
			Tags: []string{
				"env:test",
				"service:datadogexporter",
				fmt.Sprintf("series:%d", i),
				fmt.Sprintf("batch:%s", prefix),
			},
			Host:     "test-host",
			Interval: 10,
			Points: []sketches.SketchPoint{
				{
					Ts:     1704067200 + int64(seed*100+i),
					Sketch: s,
				},
			},
		}
	}
	return sl
}

func TestPushSketchesCompressionReuse(t *testing.T) {
	type capturedSketchReq struct {
		contentEncoding string
		contentType     string
		contentLength   int64
		body            []byte
	}

	var mu sync.Mutex
	var captured []capturedSketchReq

	exp := newTestMetricsExporterWithTransport(t, roundTripFunc(func(req *http.Request) (*http.Response, error) {
		body, err := io.ReadAll(req.Body)
		if err != nil {
			return nil, err
		}
		mu.Lock()
		captured = append(captured, capturedSketchReq{
			contentEncoding: req.Header.Get("Content-Encoding"),
			contentType:     req.Header.Get("Content-Type"),
			contentLength:   req.ContentLength,
			body:            body,
		})
		mu.Unlock()
		return &http.Response{
			StatusCode: http.StatusAccepted,
			Header:     http.Header{},
			Body:       http.NoBody,
		}, nil
	}))

	verifySketchReq := func(t *testing.T, got capturedSketchReq, rawExpected []byte, expectedPayload *gogen.SketchPayload) {
		t.Helper()
		assert.Equal(t, "gzip", got.contentEncoding)
		assert.Equal(t, "application/x-protobuf", got.contentType)
		assert.Equal(t, int64(len(got.body)), got.contentLength)
		assert.Less(t, len(got.body), len(rawExpected), "expected compressed sketch payload to be smaller than raw protobuf")

		zr, err := gzip.NewReader(bytes.NewReader(got.body))
		require.NoError(t, err)
		decompressed, err := io.ReadAll(zr)
		require.NoError(t, err)
		require.NoError(t, zr.Close())
		assert.Equal(t, rawExpected, decompressed)

		var actualPayload gogen.SketchPayload
		require.NoError(t, actualPayload.Unmarshal(decompressed))
		assert.Equal(t, *expectedPayload, actualPayload)
	}

	t.Run("sequential", func(t *testing.T) {
		const iterations = 5
		for i := range iterations {
			mu.Lock()
			captured = captured[:0]
			mu.Unlock()

			sl := makeSketchSeriesList(fmt.Sprintf("seq_%d", i), 12, i+1)
			raw, err := sl.Marshal()
			require.NoError(t, err)
			var expected gogen.SketchPayload
			require.NoError(t, expected.Unmarshal(raw))

			require.NoError(t, exp.pushSketches(t.Context(), sl))

			mu.Lock()
			require.Len(t, captured, 1)
			got := captured[0]
			mu.Unlock()

			verifySketchReq(t, got, raw, &expected)
		}
	})

	t.Run("concurrent", func(t *testing.T) {
		mu.Lock()
		captured = captured[:0]
		mu.Unlock()

		const (
			workers    = 8
			iterations = 10
		)

		type expectedEntry struct {
			raw     []byte
			payload *gogen.SketchPayload
		}
		expectedByFirstMetric := make(map[string]expectedEntry, workers*iterations)
		batches := make([][]sketches.SketchSeriesList, workers)

		for w := range workers {
			batches[w] = make([]sketches.SketchSeriesList, iterations)
			for iter := range iterations {
				prefix := fmt.Sprintf("worker_%d_iter_%d", w, iter)
				sl := makeSketchSeriesList(prefix, 10, w*100+iter+1)
				raw, err := sl.Marshal()
				require.NoError(t, err)
				var pb gogen.SketchPayload
				require.NoError(t, pb.Unmarshal(raw))

				batches[w][iter] = sl
				expectedByFirstMetric[sl[0].Name] = expectedEntry{
					raw:     raw,
					payload: &pb,
				}
			}
		}

		var wg sync.WaitGroup
		for w := range workers {
			wg.Go(func() {
				for iter := range iterations {
					assert.NoError(t, exp.pushSketches(t.Context(), batches[w][iter]))
				}
			})
		}
		wg.Wait()

		mu.Lock()
		reqs := make([]capturedSketchReq, len(captured))
		copy(reqs, captured)
		mu.Unlock()

		require.Len(t, reqs, workers*iterations)

		seen := make(map[string]struct{}, len(expectedByFirstMetric))
		for _, got := range reqs {
			zr, err := gzip.NewReader(bytes.NewReader(got.body))
			require.NoError(t, err)
			decompressed, err := io.ReadAll(zr)
			require.NoError(t, err)
			require.NoError(t, zr.Close())

			var pb gogen.SketchPayload
			require.NoError(t, pb.Unmarshal(decompressed))
			require.NotEmpty(t, pb.Sketches)

			key := pb.Sketches[0].Metric
			expEntry, ok := expectedByFirstMetric[key]
			require.Truef(t, ok, "unexpected sketch metric key %q", key)
			_, dup := seen[key]
			require.Falsef(t, dup, "duplicate sketch metric key %q", key)
			seen[key] = struct{}{}

			verifySketchReq(t, got, expEntry.raw, expEntry.payload)
		}
		assert.Len(t, seen, len(expectedByFirstMetric))
	})
}
