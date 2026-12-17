//go:generate ../../../tools/readme_config_includer/generator
package prometheus_relabel

import (
	_ "embed"
	"fmt"
	"hash/fnv"
	"os"
	"regexp"
	"strings"

	"gopkg.in/yaml.v3"

	"github.com/influxdata/telegraf"
	"github.com/influxdata/telegraf/plugins/processors"
)

//go:embed sample.conf
var sampleConfig string

// Once the cache holds this many entries it is cleared and refilled.
// Protects against unbounded growth from process churn (new cmdlines).
const defaultMaxCacheEntries = 500000

type Prometheus_Relabel struct {
	File string `toml:"file"`
	// Anchored wraps every regex in ^(?:...)$ like Prometheus does.
	// Default false = same substring matching as the previous version.
	Anchored        bool `toml:"anchored"`
	MaxCacheEntries int  `toml:"max_cache_entries"`
	// AddAsTag sets the replacement labels as tags (default) so aggregators
	// group by them. false = string fields, the behaviour of earlier versions.
	AddAsTag bool `toml:"add_as_tag"`

	Log telegraf.Logger `toml:"-"`

	rules     []rule
	keyLabels []string       // every source label used by any rule (except __name__)
	cache     map[uint64]int // cache key -> index into rules, -1 = no rule matched
}

// RelabelConfig is one entry of the YAML file.
// "replacement" may be a map (workload: ..., workload_class: ...)
// or a plain string combined with "target_label" (old format).
type RelabelConfig struct {
	Source_labels []string  `yaml:"source_labels"`
	Regex         string    `yaml:"regex"`
	Replacement   yaml.Node `yaml:"replacement"`
	Target_label  string    `yaml:"target_label"`
}

type rule struct {
	sourceLabels []string
	regexes      []*regexp.Regexp // precompiled once in Init
	labels       []label          // labels to set, in file order
}

type label struct {
	key   string
	value string
}

func (*Prometheus_Relabel) SampleConfig() string {
	return sampleConfig
}

func (p *Prometheus_Relabel) Init() error {
	if p.MaxCacheEntries <= 0 {
		p.MaxCacheEntries = defaultMaxCacheEntries
	}
	p.cache = make(map[uint64]int)
	if len(p.File) == 0 {
		return nil
	}

	yamlFile, err := os.ReadFile(p.File)
	if err != nil {
		return fmt.Errorf("reading %q: %w", p.File, err)
	}
	var configs []RelabelConfig
	if err := yaml.Unmarshal(yamlFile, &configs); err != nil {
		return fmt.Errorf("parsing %q: %w", p.File, err)
	}

	seen := make(map[string]bool)
	p.rules = make([]rule, 0, len(configs))
	for i, c := range configs {
		parts := strings.Split(c.Regex, ";")
		if len(parts) != len(c.Source_labels) {
			return fmt.Errorf("entry %d: %d source_labels but %d regex parts", i, len(c.Source_labels), len(parts))
		}

		r := rule{sourceLabels: c.Source_labels}
		for j, part := range parts {
			if p.Anchored {
				part = "^(?:" + part + ")$"
			}
			re, err := regexp.Compile(part)
			if err != nil {
				return fmt.Errorf("entry %d, regex part %d %q: %w", i, j, parts[j], err)
			}
			r.regexes = append(r.regexes, re)
		}

		switch c.Replacement.Kind {
		case yaml.MappingNode:
			// Keep the order from the file.
			for k := 0; k+1 < len(c.Replacement.Content); k += 2 {
				r.labels = append(r.labels, label{
					key:   c.Replacement.Content[k].Value,
					value: c.Replacement.Content[k+1].Value,
				})
			}
		case yaml.ScalarNode:
			if c.Target_label == "" {
				return fmt.Errorf("entry %d: string replacement without target_label", i)
			}
			r.labels = append(r.labels, label{key: c.Target_label, value: c.Replacement.Value})
		case 0:
			// no replacement given: rule matches but sets nothing
		default:
			return fmt.Errorf("entry %d: replacement must be a map or a string", i)
		}

		for _, l := range c.Source_labels {
			if l != "__name__" && !seen[l] {
				seen[l] = true
				p.keyLabels = append(p.keyLabels, l)
			}
		}
		p.rules = append(p.rules, r)
	}

	if p.Log != nil {
		p.Log.Infof("loaded %d rules from %q, cache key labels: %v", len(p.rules), p.File, p.keyLabels)
	}
	return nil
}

// value returns a tag, or a string field if no tag of that name exists.
func value(m telegraf.Metric, name string) (string, bool) {
	if name == "__name__" {
		return m.Name(), true
	}
	if v, ok := m.GetTag(name); ok {
		return v, true
	}
	if f, ok := m.GetField(name); ok {
		if s, ok := f.(string); ok {
			return s, true
		}
	}
	return "", false
}

// cacheKey hashes the metric name plus the value of every label any rule
// looks at. Two metrics share a key only if no rule can tell them apart,
// so a cached result is always the same as evaluating the rules again.
// (The old version used metric.HashID(), which ignores fields such as
// cmdline, so different processes on one host shared a cache entry.)
func (p *Prometheus_Relabel) cacheKey(m telegraf.Metric) uint64 {
	h := fnv.New64a()
	h.Write([]byte(m.Name()))
	for _, l := range p.keyLabels {
		v, ok := value(m, l)
		h.Write([]byte{0})
		if ok {
			h.Write([]byte{1}) // distinguish "missing" from "empty"
			h.Write([]byte(v))
		}
	}
	return h.Sum64()
}

func (p *Prometheus_Relabel) match(m telegraf.Metric) int {
	for i := range p.rules {
		r := &p.rules[i]
		ok := true
		for j, l := range r.sourceLabels {
			v, found := value(m, l)
			if !found || !r.regexes[j].MatchString(v) {
				ok = false
				break
			}
		}
		if ok {
			return i // first matching rule wins
		}
	}
	return -1
}

func (p *Prometheus_Relabel) Apply(metrics ...telegraf.Metric) []telegraf.Metric {
	for _, m := range metrics {
		key := p.cacheKey(m)
		idx, ok := p.cache[key]
		if !ok {
			idx = p.match(m)
			if len(p.cache) >= p.MaxCacheEntries {
				p.cache = make(map[uint64]int)
			}
			p.cache[key] = idx
		}
		if idx < 0 {
			continue
		}
		for _, l := range p.rules[idx].labels {
			if p.AddAsTag {
				// A field of the same name would be exported next to the tag
				// with string_as_label and clash, so the tag replaces it.
				m.RemoveField(l.key)
				m.AddTag(l.key, l.value)
			} else {
				m.AddField(l.key, l.value)
			}
		}
	}
	return metrics
}

func init() {
	processors.Add("prometheus_relabel", func() telegraf.Processor {
		return &Prometheus_Relabel{AddAsTag: true}
	})
}
