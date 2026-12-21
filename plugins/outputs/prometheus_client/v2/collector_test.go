package v2

import (
	"fmt"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/require"

	"github.com/influxdata/telegraf"
	"github.com/influxdata/telegraf/metric"
	serializers_prometheus "github.com/influxdata/telegraf/plugins/serializers/prometheus"
)

const fieldsPerProcess = 30 // roughly what a nimon_processes metric carries

func newTestCollector(tb testing.TB, expire time.Duration) *Collector {
	tb.Helper()
	var mappings serializers_prometheus.MetricTypes
	require.NoError(tb, mappings.Init())
	return NewCollector(expire, false, false, mappings, "legacy")
}

// processMetrics builds n process metrics with fieldsPerProcess numeric fields
// each, so every metric becomes fieldsPerProcess series in the collection.
func processMetrics(n, offset int, ts time.Time) []telegraf.Metric {
	out := make([]telegraf.Metric, 0, n)
	for i := range n {
		fields := make(map[string]interface{}, fieldsPerProcess)
		for f := range fieldsPerProcess {
			fields[fmt.Sprintf("f%02d", f)] = float64(i + f)
		}
		out = append(out, metric.New(
			"nimon_processes",
			map[string]string{
				"host":     "host01",
				"workload": fmt.Sprintf("wl%03d", (offset+i)%100),
				"pid":      fmt.Sprintf("%d", offset+i),
			},
			fields,
			ts,
		))
	}
	return out
}

func collect(c *Collector) int {
	ch := make(chan prometheus.Metric, 1024)
	done := make(chan int)
	go func() {
		n := 0
		for range ch {
			n++
		}
		done <- n
	}()
	c.Collect(ch)
	close(ch)
	return <-done
}

// Series are still evicted after expiration_interval when Add() no longer
// expires: Collect() does it.
func TestExpireOnCollect(t *testing.T) {
	c := newTestCollector(t, 50*time.Millisecond)
	require.NoError(t, c.Add(processMetrics(10, 0, time.Now())))
	require.Equal(t, 10*fieldsPerProcess, collect(c))

	time.Sleep(100 * time.Millisecond)
	require.Equal(t, 0, collect(c), "expired series must be gone on the next scrape")
}

// Add() must not drop or change any value; it only stores.
func TestAddKeepsAllSeries(t *testing.T) {
	c := newTestCollector(t, time.Hour)
	require.NoError(t, c.Add(processMetrics(100, 0, time.Now())))
	require.NoError(t, c.Add(processMetrics(100, 100, time.Now())))
	require.Equal(t, 200*fieldsPerProcess, collect(c))
}

// BenchmarkAdd measures one flush (a batch of 1000 metrics for one host)
// into a collector that already holds `existing` series. The batch reuses the
// same series each iteration so the collection size stays constant.
func BenchmarkAdd(b *testing.B) {
	for _, procs := range []int{1_000, 10_000} {
		existing := procs * fieldsPerProcess
		b.Run(fmt.Sprintf("series=%d", existing), func(b *testing.B) {
			c := newTestCollector(b, time.Hour)
			now := time.Now()
			require.NoError(b, c.Add(processMetrics(procs, 0, now)))
			batch := processMetrics(1000, 0, now)
			b.ReportAllocs()
			b.ResetTimer()
			for b.Loop() {
				if err := c.Add(batch); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
