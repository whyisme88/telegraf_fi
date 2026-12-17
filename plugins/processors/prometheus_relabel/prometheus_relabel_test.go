package prometheus_relabel

import (
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/influxdata/telegraf"
	"github.com/influxdata/telegraf/metric"
	"github.com/influxdata/telegraf/plugins/aggregators/basicstats"
	"github.com/influxdata/telegraf/testutil"
)

func ruleFile(t testing.TB, content string) string {
	f := filepath.Join(t.TempDir(), "relabel.yml")
	require.NoError(t, os.WriteFile(f, []byte(content), 0o600))
	return f
}

func newPlugin(t testing.TB, content string, mod func(*Prometheus_Relabel)) *Prometheus_Relabel {
	p := &Prometheus_Relabel{File: ruleFile(t, content), AddAsTag: true, Log: testutil.Logger{}}
	if mod != nil {
		mod(p)
	}
	require.NoError(t, p.Init())
	return p
}

func proc(host, pid, cmdline string, cpu float64) telegraf.Metric {
	return metric.New("nimon_processes",
		map[string]string{"host": host, "pid": pid},
		map[string]interface{}{"cpu": cpu, "cmdline": cmdline},
		time.Unix(0, 0))
}

const cmdRules = `
- source_labels: [__name__, cmdline]
  regex: 'nimon_processes;.*oracle.*'
  replacement:
    workload: db
    workload_class: oracle
- source_labels: [__name__, cmdline]
  regex: 'nimon_processes;.*java.*'
  replacement: app
  target_label: workload
`

func TestMapAndStringReplacement(t *testing.T) {
	p := newPlugin(t, cmdRules, nil)
	out := p.Apply(proc("h1", "1", "/u01/oracle/bin/ora_pmon", 1), proc("h1", "2", "/usr/bin/java -jar x", 1))

	w, _ := out[0].GetTag("workload")
	c, _ := out[0].GetTag("workload_class")
	require.Equal(t, "db", w)
	require.Equal(t, "oracle", c)
	w, _ = out[1].GetTag("workload")
	require.Equal(t, "app", w)
	require.False(t, out[1].HasTag("workload_class"))
}

// The old version keyed its cache on name+tags only, so a process with the
// same tags but a different cmdline field got the cached workload of the
// first one.
func TestCacheDistinguishesFieldValues(t *testing.T) {
	p := newPlugin(t, cmdRules, nil)
	a := p.Apply(proc("h1", "42", "/u01/oracle/bin/ora_pmon", 1))[0]
	b := p.Apply(proc("h1", "42", "/usr/bin/java -jar app.jar", 1))[0]
	wa, _ := a.GetTag("workload")
	wb, _ := b.GetTag("workload")
	require.Equal(t, "db", wa)
	require.Equal(t, "app", wb)
}

func TestAnchored(t *testing.T) {
	rules := "- source_labels: [cpu,host]\n  regex: 'cpu6;.*'\n  replacement: 'wa2111'\n  target_label: workload\n"
	for _, tc := range []struct {
		anchored bool
		cpu      string
		match    bool
	}{
		{false, "cpu6", true},
		{false, "cpu61", true}, // substring match, the default
		{true, "cpu6", true},
		{true, "cpu61", false},
	} {
		p := newPlugin(t, rules, func(p *Prometheus_Relabel) { p.Anchored = tc.anchored })
		m := metric.New("cpu", map[string]string{"cpu": tc.cpu, "host": "h"}, map[string]interface{}{"x": 1.0}, time.Unix(0, 0))
		require.Equal(t, tc.match, p.Apply(m)[0].HasTag("workload"), "anchored=%v cpu=%s", tc.anchored, tc.cpu)
	}
}

func TestAddAsField(t *testing.T) {
	p := newPlugin(t, cmdRules, func(p *Prometheus_Relabel) { p.AddAsTag = false })
	m := p.Apply(proc("h1", "1", "oracle", 1))[0]
	v, ok := m.GetField("workload")
	require.True(t, ok)
	require.Equal(t, "db", v)
	require.False(t, m.HasTag("workload"))
}

func TestTagReplacesFieldOfSameName(t *testing.T) {
	p := newPlugin(t, cmdRules, nil)
	m := proc("h1", "1", "oracle", 1)
	m.AddField("workload", "stale")
	m = p.Apply(m)[0]
	require.False(t, m.HasField("workload"))
	w, _ := m.GetTag("workload")
	require.Equal(t, "db", w)
}

func TestSecondStageReadsFirstStageTag(t *testing.T) {
	p1 := newPlugin(t, cmdRules, nil)
	p2 := newPlugin(t, "- source_labels: [workload]\n  regex: '^db$'\n  replacement: 'billing_db'\n  target_label: cost_center\n", nil)
	m := p2.Apply(p1.Apply(proc("h1", "1", "oracle", 1))...)[0]
	cc, _ := m.GetTag("cost_center")
	require.Equal(t, "billing_db", cc)
}

func TestNoMatchLeavesMetricUnchanged(t *testing.T) {
	p := newPlugin(t, cmdRules, nil)
	in := proc("h1", "1", "/bin/bash", 1)
	want := in.Copy()
	testutil.RequireMetricEqual(t, want, p.Apply(in)[0])
}

func TestInitErrors(t *testing.T) {
	for name, content := range map[string]string{
		"unbalanced":         "- source_labels: [a, b]\n  regex: 'x'\n  replacement: y\n  target_label: z\n",
		"bad regex":          "- source_labels: [a]\n  regex: '('\n  replacement: y\n  target_label: z\n",
		"string w/o target":  "- source_labels: [a]\n  regex: 'x'\n  replacement: y\n",
		"replacement a list": "- source_labels: [a]\n  regex: 'x'\n  replacement: [y]\n",
		"not yaml list":      "foo: bar\n",
	} {
		p := &Prometheus_Relabel{File: ruleFile(t, content)}
		require.Error(t, p.Init(), name)
	}
	require.Error(t, (&Prometheus_Relabel{File: "/nonexistent/relabel.yml"}).Init())
}

func TestEmptyFileIsNoop(t *testing.T) {
	p := &Prometheus_Relabel{}
	require.NoError(t, p.Init())
	in := proc("h1", "1", "oracle", 1)
	require.Len(t, p.Apply(in), 1) // the old version panicked here (nil map)
}

func TestCacheBounded(t *testing.T) {
	p := newPlugin(t, cmdRules, func(p *Prometheus_Relabel) { p.MaxCacheEntries = 10 })
	for i := 0; i < 100; i++ {
		p.Apply(proc("h1", "1", "cmd"+strconv.Itoa(i), 1))
	}
	require.LessOrEqual(t, len(p.cache), 10)
}

// Per-workload sums must survive relabel -> drop pid/cmdline -> basicstats sum.
// With labels as fields (old behaviour) the aggregator ignores the workload
// and merges all workloads of a host, so the per-workload sums are lost.
func TestPerWorkloadSumsThroughAggregation(t *testing.T) {
	type row struct {
		cmd string
		cpu float64
	}
	rows := []row{
		{"/u01/oracle/bin/ora_pmon", 1.5}, {"/u01/oracle/bin/ora_smon", 2.5},
		{"/usr/bin/java -jar a", 4}, {"/usr/bin/java -jar b", 3},
		{"/bin/bash", 7},
	}
	want := map[string]float64{"db": 4, "app": 7, "": 7}

	sums := func(asTag bool) map[string]float64 {
		p := newPlugin(t, cmdRules, func(p *Prometheus_Relabel) { p.AddAsTag = asTag })
		agg := &basicstats.BasicStats{Stats: []string{"sum"}, Log: testutil.Logger{}}
		require.NoError(t, agg.Init())
		agg.Reset() // allocates the cache, as the agent does before the first period
		for i, r := range rows {
			m := p.Apply(proc("h1", strconv.Itoa(i), r.cmd, r.cpu))[0]
			m.RemoveTag("pid") // dropped before aggregation, e.g. by processors.override
			m.RemoveField("cmdline")
			agg.Add(m)
		}
		var acc testutil.Accumulator
		agg.Push(&acc)
		out := make(map[string]float64)
		for _, m := range acc.GetTelegrafMetrics() {
			w, _ := m.GetTag("workload")
			v, _ := m.GetField("cpu_sum")
			out[w] += v.(float64)
		}
		return out
	}

	require.Equal(t, want, sums(true))
	require.Equal(t, map[string]float64{"": 18}, sums(false), "field mode merges workloads")
}

func genRules(n int) string {
	s := ""
	for i := 0; i < n; i++ {
		s += fmt.Sprintf("- source_labels: [__name__, cmdline, host]\n  regex: 'nimon_processes;.*app%d .*;host.*'\n  replacement: 'w%d'\n  target_label: workload\n", i, i)
	}
	return s
}

func benchApply(b *testing.B, distinct int) {
	p := newPlugin(b, genRules(300), nil)
	ms := make([]telegraf.Metric, 0, distinct)
	for i := 0; i < distinct; i++ {
		ms = append(ms, proc(fmt.Sprintf("host%d", i%50), strconv.Itoa(i), fmt.Sprintf("/opt/app%d -x %d", i%300, i), 1))
	}
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		p.Apply(ms[i%len(ms)].Copy())
	}
}

// Cache hits: the same processes are reported every interval.
func BenchmarkApplyCached(b *testing.B) { benchApply(b, 2000) }

// Cache misses: every metric is a new process (cache cleared at 1000).
func BenchmarkApplyUncached(b *testing.B) {
	p := newPlugin(b, genRules(300), func(p *Prometheus_Relabel) { p.MaxCacheEntries = 1000 })
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		p.Apply(proc("host1", strconv.Itoa(i), fmt.Sprintf("/opt/app%d -x %d", i%300, i), 1))
	}
}
