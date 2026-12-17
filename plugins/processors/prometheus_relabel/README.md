# Prometheus Relabel Processor Plugin

This plugin sets labels such as `workload` and `workload_class` on metrics
using Prometheus-style relabel rules read from a YAML file. It is used to
attribute process metrics to workloads before high-cardinality labels such as
`pid`, `process_name` or `cmdline` are dropped and the values are aggregated.

Rules are compiled once at startup. The result for a metric is cached by the
metric name and the values of every label any rule reads, so two metrics share
a cached result only when no rule can tell them apart.

## Global configuration options <!-- @/docs/includes/plugin_config.md -->

Plugins support additional global and plugin configuration settings for tasks
such as modifying metrics, tags, and fields, creating aliases, and configuring
plugin ordering. See [CONFIGURATION.md][CONFIGURATION.md] for more details.

[CONFIGURATION.md]: ../../../docs/CONFIGURATION.md#plugins

## Configuration

```toml @sample.conf
# Set workload labels from Prometheus-style relabel rules loaded from YAML
[[processors.prometheus_relabel]]
  ## YAML file with the rules. Each rule has source_labels, a regex with one
  ## part per source label separated by ";", and either
  ##   replacement: "value" + target_label: "label"     (one label), or
  ##   replacement: {label1: value1, label2: value2}   (several labels).
  ## Source labels are looked up as tags first, then as string fields;
  ## "__name__" is the metric name. The first matching rule wins.
  file = "/etc/telegraf/relabel.yml"

  ## Wrap every regex part in ^(?:...)$ like Prometheus does.
  ## false matches substrings: "cpu6" also matches "cpu61".
  # anchored = false

  ## Add the labels as tags (true) or as string fields (false, the behaviour
  ## of earlier versions). Aggregators only group by tags, so per-workload
  ## sums need tags.
  # add_as_tag = true

  ## The rule result is cached per metric name + values of all source labels.
  ## The cache is cleared when it reaches this size.
  # max_cache_entries = 500000
```

## Rule file example

```yaml
- source_labels: [__name__, cmdline]
  regex: 'nimon_processes;.*oracle.*'
  replacement:
    workload: db
    workload_class: oracle
- source_labels: [cpu, host]
  regex: 'cpu6;.*'
  replacement: 'wa2111'
  target_label: workload
```

A regex must not contain `;`, because `;` separates the parts.

## Behaviour notes

- With `add_as_tag = true`, a string field of the same name is removed so the
  label is exported once.
- With `outputs.prometheus_client` and `string_as_label = true`, tags and
  string fields both become Prometheus labels, so the exported series are the
  same in both modes.
- With `add_as_tag = false`, aggregators such as `basicstats` ignore the label
  and sum all workloads of a host together.
