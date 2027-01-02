// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

//go:build !solaris && !freebsd

package datadogexporter

import (
	"fmt"
	"math/rand/v2"
	"net/http"
	"testing"

	"github.com/DataDog/datadog-agent/pkg/util/quantile"
	"github.com/stretchr/testify/require"

	"github.com/open-telemetry/opentelemetry-collector-contrib/exporter/datadogexporter/internal/metrics/sketches"
)

func makeBenchmarkSketchSeriesList(count int) sketches.SketchSeriesList {
	rng := rand.New(rand.NewPCG(1, 2))
	qcfg := quantile.Default()
	sl := make(sketches.SketchSeriesList, count)
	for i := range count {
		s := &quantile.Sketch{}
		for j := range 20 {
			s.Insert(qcfg, rng.Float64()*1000+float64(j))
		}
		sl[i] = sketches.SketchSeries{
			Name: fmt.Sprintf("http.server.request.duration.%d", i%10),
			Tags: []string{
				"env:prod",
				"service:checkout",
				"http.request.method:GET",
				"http.response.status_code:200",
				fmt.Sprintf("instance:host-%03d", i),
			},
			Host:     fmt.Sprintf("host-%03d", i%20),
			Interval: 10,
			Points: []sketches.SketchPoint{
				{
					Ts:     1704067200 + int64(i),
					Sketch: s,
				},
			},
		}
	}
	return sl
}

func BenchmarkPushSketches(b *testing.B) {
	for _, count := range []int{10, 100, 1000} {
		sl := makeBenchmarkSketchSeriesList(count)
		raw, err := sl.Marshal()
		require.NoError(b, err)

		b.Run(fmt.Sprintf("%d_sketches", count), func(b *testing.B) {
			var size int64
			exp := newTestMetricsExporterWithTransport(b, roundTripFunc(func(req *http.Request) (*http.Response, error) {
				size = req.ContentLength
				return &http.Response{
					StatusCode: http.StatusAccepted,
					Header:     http.Header{},
					Body:       http.NoBody,
				}, nil
			}))

			b.SetBytes(int64(len(raw)))
			b.ReportAllocs()
			for b.Loop() {
				if err := exp.pushSketches(b.Context(), sl); err != nil {
					b.Fatal(err)
				}
			}
			b.ReportMetric(float64(size), "output-B/op")
		})
	}
}
