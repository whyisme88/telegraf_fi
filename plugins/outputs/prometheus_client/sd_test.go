package prometheus_client

import (
	"bufio"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/influxdata/telegraf"
	"github.com/influxdata/telegraf/config"
	"github.com/influxdata/telegraf/metric"
	"github.com/influxdata/telegraf/testutil"
)

func newSDPlugin(t testing.TB) *PrometheusClient {
	p := &PrometheusClient{
		Listen:             "127.0.0.1:0",
		MetricVersion:      2,
		SDPath:             "/sda",
		SDTag:              "host",
		ExpirationInterval: config.Duration(120 * time.Second),
		StringAsLabel:      true,
		Log:                testutil.Logger{},
	}
	require.NoError(t, p.Init())
	require.NoError(t, p.Connect())
	t.Cleanup(func() { require.NoError(t, p.Close()) })
	return p
}

func sdBatch(n, hosts int) []telegraf.Metric {
	out := make([]telegraf.Metric, 0, n)
	for i := 0; i < n; i++ {
		out = append(out, metric.New("nimon_processes",
			map[string]string{"host": fmt.Sprintf("h%03d", i%hosts), "pid": strconv.Itoa(i)},
			map[string]interface{}{"cpu": 1.0},
			time.Now()))
	}
	return out
}

func httpGet(t testing.TB, url string) (int, string) {
	resp, err := http.Get(url)
	require.NoError(t, err)
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	require.NoError(t, err)
	return resp.StatusCode, string(body)
}

// sumSeries sums every sample of the given metric family in a text exposition.
func sumSeries(body, name string) (sum float64, count int) {
	sc := bufio.NewScanner(strings.NewReader(body))
	sc.Buffer(make([]byte, 1<<20), 1<<24)
	for sc.Scan() {
		line := sc.Text()
		if strings.HasPrefix(line, name+"{") || strings.HasPrefix(line, name+" ") {
			f := strings.Fields(line)
			v, err := strconv.ParseFloat(f[len(f)-1], 64)
			if err == nil {
				sum += v
				count++
			}
		}
	}
	return sum, count
}

func TestSDPerHostSumsPreserved(t *testing.T) {
	p := newSDPlugin(t)
	const n, hosts = 6000, 20
	require.NoError(t, p.Write(sdBatch(n, hosts)))

	total := 0.0
	for h := 0; h < hosts; h++ {
		code, body := httpGet(t, fmt.Sprintf("%s/metrics/host/h%03d", p.SDURL(), h))
		require.Equal(t, http.StatusOK, code)
		s, c := sumSeries(body, "nimon_processes_cpu")
		require.Equal(t, n/hosts, c, "series for host h%03d", h)
		require.NotContains(t, body, "go_goroutines", "self metrics belong on the main path only")
		total += s
	}
	require.InDelta(t, float64(n), total, 1e-9)
}

func TestSDTargetsAndErrors(t *testing.T) {
	p := newSDPlugin(t)
	require.NoError(t, p.Write(sdBatch(30, 3)))
	untagged := metric.New("cpu", map[string]string{}, map[string]interface{}{"x": 1.0}, time.Now())
	require.NoError(t, p.Write([]telegraf.Metric{untagged}))

	code, body := httpGet(t, p.SDURL())
	require.Equal(t, http.StatusOK, code)
	var sd []PrometheusSDListTargets
	require.NoError(t, json.Unmarshal([]byte(body), &sd))
	require.Len(t, sd, 1)
	require.Equal(t, []string{
		p.SDURL() + "/metrics/host/h000",
		p.SDURL() + "/metrics/host/h001",
		p.SDURL() + "/metrics/host/h002",
	}, sd[0].Targets)

	code, _ = httpGet(t, p.SDURL()+"/metrics/host/unknown")
	require.Equal(t, http.StatusNotFound, code)
	code, _ = httpGet(t, p.SDURL()+"/metrics/other/h000")
	require.Equal(t, http.StatusBadRequest, code)

	// Untagged metrics and the self metrics are served on the main path.
	code, body = httpGet(t, p.URL())
	require.Equal(t, http.StatusOK, code)
	require.Contains(t, body, "cpu_x ")
	require.Contains(t, body, "go_goroutines")
}

// The old version aborted the process with
// "fatal error: concurrent map read and map write" under this load.
func TestSDConcurrentScrapeAndWrite(t *testing.T) {
	p := newSDPlugin(t)
	var stop atomic.Bool
	var wg sync.WaitGroup
	var scrapes atomic.Int64
	for g := 0; g < 8; g++ {
		wg.Go(func() {
			for i := 0; !stop.Load(); i++ {
				for _, u := range []string{p.SDURL(), fmt.Sprintf("%s/metrics/host/h%03d", p.SDURL(), (g*31+i)%50)} {
					resp, err := http.Get(u)
					if err != nil {
						continue
					}
					_, _ = io.Copy(io.Discard, resp.Body)
					resp.Body.Close()
				}
				scrapes.Add(1)
			}
		})
	}
	for r := 0; r < 5; r++ {
		require.NoError(t, p.Write(sdBatch(20000, 50)))
	}
	stop.Store(true)
	wg.Wait()
	// The client may have dialled spare connections that never sent a
	// request; the server's Shutdown waits up to 5s for those.
	http.DefaultClient.CloseIdleConnections()
	require.Positive(t, scrapes.Load())
}

func TestSDPruneStaleHosts(t *testing.T) {
	p := newSDPlugin(t)
	require.NoError(t, p.Write(sdBatch(4, 2)))

	p.mu.Lock()
	p.hosts["h000"].lastSeen = time.Now().Add(-time.Hour)
	p.mu.Unlock()
	p.lastPrune = time.Time{}
	p.pruneStaleHosts(time.Now())

	p.mu.RLock()
	_, stale := p.hosts["h000"]
	_, fresh := p.hosts["h001"]
	p.mu.RUnlock()
	require.False(t, stale)
	require.True(t, fresh)

	code, _ := httpGet(t, p.SDURL()+"/metrics/host/h000")
	require.Equal(t, http.StatusNotFound, code)
}

func BenchmarkSDWrite(b *testing.B) {
	p := newSDPlugin(b)
	batch := sdBatch(60000, 10)
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if err := p.Write(batch); err != nil {
			b.Fatal(err)
		}
	}
}
