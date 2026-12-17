//go:build !custom || processors || processors.prometheus_relabel

package all

import _ "github.com/influxdata/telegraf/plugins/processors/prometheus_relabel" // register plugin
