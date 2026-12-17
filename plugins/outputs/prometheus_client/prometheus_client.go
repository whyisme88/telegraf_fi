//go:generate ../../../tools/readme_config_includer/generator
package prometheus_client

import (
	"context"
	"crypto/tls"
	_ "embed"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/url"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/mdlayher/vsock"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
	"github.com/prometheus/client_golang/prometheus/promhttp"

	"github.com/influxdata/telegraf"
	"github.com/influxdata/telegraf/config"
	"github.com/influxdata/telegraf/internal"
	common_tls "github.com/influxdata/telegraf/plugins/common/tls"
	"github.com/influxdata/telegraf/plugins/outputs"
	"github.com/influxdata/telegraf/plugins/outputs/prometheus_client/v1"
	"github.com/influxdata/telegraf/plugins/outputs/prometheus_client/v2"
	serializers_prometheus "github.com/influxdata/telegraf/plugins/serializers/prometheus"
)

//go:embed sample.conf
var sampleConfig string

const (
	defaultListen             = ":9273"
	defaultPath               = "/metrics"
	defaultExpirationInterval = config.Duration(60 * time.Second)
	defaultReadTimeout        = 10 * time.Second
	defaultWriteTimeout       = 10 * time.Second
	defaultSDPath             = "/sd"
	defaultSDTag              = "instance"
	defaultNameSanitization   = "legacy"

	// Metrics without the SD tag are served on the main p.Path endpoint
	// (previously they were collected into a registry nobody could scrape).
	defaultHostKey = "\x00default"

	// A host is removed from SD and memory once it has not sent anything for
	// pruneFactor * expiration_interval. By then all its series are expired
	// anyway, so this only removes empty scrape targets.
	pruneFactor        = 2
	pruneCheckInterval = time.Minute
)

type Collector interface {
	Describe(ch chan<- *prometheus.Desc)
	Collect(ch chan<- prometheus.Metric)
	Add(metrics []telegraf.Metric) error
}

// hostEntry holds everything needed to serve one SD target.
type hostEntry struct {
	registry  *prometheus.Registry
	collector Collector
	handler   http.Handler // cached, built once per host
	lastSeen  time.Time    // guarded by PrometheusClient.mu
}

type PrometheusClient struct {
	Listen             string                             `toml:"listen"`
	ReadTimeout        config.Duration                    `toml:"read_timeout"`
	WriteTimeout       config.Duration                    `toml:"write_timeout"`
	MetricVersion      int                                `toml:"metric_version"`
	BasicUsername      string                             `toml:"basic_username"`
	BasicPassword      config.Secret                      `toml:"basic_password"`
	IPRange            []string                           `toml:"ip_range"`
	ExpirationInterval config.Duration                    `toml:"expiration_interval"`
	Path               string                             `toml:"path"`
	SDPath             string                             `toml:"sdpath"`
	SDTag              string                             `toml:"sdtag"`
	CollectorsExclude  []string                           `toml:"collectors_exclude"`
	StringAsLabel      bool                               `toml:"string_as_label"`
	ExportTimestamp    bool                               `toml:"export_timestamp"`
	TypeMappings       serializers_prometheus.MetricTypes `toml:"metric_types"`
	NameSanitization   string                             `toml:"name_sanitization"`
	HTTPHeaders        map[string]*config.Secret          `toml:"http_headers"`
	Log                telegraf.Logger                    `toml:"-"`

	common_tls.ServerConfig

	// mu guards hosts and every hostEntry.lastSeen. HTTP handlers run
	// concurrently with Write(); unsynchronised map access here can make the
	// Go runtime abort the whole process ("concurrent map read and map write").
	mu        sync.RWMutex
	hosts     map[string]*hostEntry
	lastPrune time.Time

	mainRegistry *prometheus.Registry

	server *http.Server
	url    *url.URL
	SDurl  *url.URL
	wg     sync.WaitGroup
}

type PrometheusSDListTargets struct {
	Targets []string `json:"targets"`
}

func (*PrometheusClient) SampleConfig() string {
	return sampleConfig
}

func (p *PrometheusClient) Init() error {
	ipRange := make([]*net.IPNet, 0, len(p.IPRange))
	for _, cidr := range p.IPRange {
		_, ipNet, err := net.ParseCIDR(cidr)
		if err != nil {
			return fmt.Errorf("error parsing ip_range: %w", err)
		}
		ipRange = append(ipRange, ipNet)
	}

	psecret, err := p.BasicPassword.Get()
	if err != nil {
		return err
	}
	password := psecret.String()
	psecret.Destroy()

	// Type mappings are static config: initialise once, not per host.
	if err := p.TypeMappings.Init(); err != nil {
		return fmt.Errorf("initializing metric_types: %w", err)
	}

	switch p.NameSanitization {
	case "":
		p.NameSanitization = defaultNameSanitization
	case "legacy", "utf8":
	default:
		return fmt.Errorf("invalid name_sanitization %q: must be \"legacy\" or \"utf8\"", p.NameSanitization)
	}

	if p.Path == "" {
		p.Path = defaultPath
	}
	if p.SDPath == "" {
		p.SDPath = defaultSDPath
	}
	if p.SDTag == "" {
		p.SDTag = defaultSDTag
	}

	// Go/process self-metrics are registered ONCE on the main registry.
	// Previously they were registered into every per-host registry, adding
	// the same Telegraf runtime series to every one of thousands of targets.
	p.mainRegistry = prometheus.NewRegistry()
	if err := p.registerDefaultCollectors(p.mainRegistry); err != nil {
		return err
	}

	p.hosts = make(map[string]*hostEntry)

	authHandler := internal.BasicAuthHandler(p.BasicUsername, password, "prometheus", onAuthError)
	rangeHandler := internal.IPRangeHandler(ipRange, onError)
	wrap := func(h http.Handler) http.Handler {
		return p.headerHandler(authHandler(rangeHandler(h)))
	}

	mainHandler := promhttp.HandlerFor(p.mainRegistry, promhttp.HandlerOpts{ErrorHandling: promhttp.ContinueOnError})

	hostPrefix := strings.TrimRight(p.SDPath, "/") + "/metrics/"
	hostHandler := http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		// Expected path: <sdpath>/metrics/<tag>/<value>
		parts := strings.Split(strings.TrimPrefix(req.URL.Path, hostPrefix), "/")
		if len(parts) != 2 || parts[1] == "" {
			http.Error(w, "expected "+hostPrefix+"<tag>/<value>", http.StatusBadRequest)
			return
		}
		if parts[0] != p.SDTag {
			http.Error(w, "wrong tag received", http.StatusBadRequest)
			return
		}

		p.mu.RLock()
		entry, ok := p.hosts[parts[1]]
		p.mu.RUnlock()
		if !ok {
			// Previously: HTTP 200 with an empty body. Prometheus treats that
			// as a successful scrape with zero samples and silently marks
			// every series stale. A 404 makes it visible as up == 0.
			http.NotFound(w, req)
			return
		}
		entry.handler.ServeHTTP(w, req)
	})

	landingPageHandler := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		if _, err := w.Write([]byte("Telegraf Output Plugin: Prometheus Client ")); err != nil {
			p.Log.Errorf("Error occurred when writing HTTP reply: %v", err)
		}
	})

	serviceDiscoveryHandler := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		base := p.SDURL() + "/metrics/" + p.SDTag + "/"

		p.mu.RLock()
		targets := make([]string, 0, len(p.hosts))
		for name := range p.hosts {
			if name != defaultHostKey {
				targets = append(targets, base+name)
			}
		}
		p.mu.RUnlock()
		sort.Strings(targets) // stable output, easier to diff/debug

		body, err := json.Marshal([]PrometheusSDListTargets{{Targets: targets}})
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		if _, err := w.Write(body); err != nil {
			p.Log.Errorf("Error occurred when writing HTTP reply: %v", err)
		}
	})

	mux := http.NewServeMux()
	mux.Handle(p.Path, wrap(mainHandler))
	mux.Handle("/", wrap(landingPageHandler))
	mux.Handle(p.SDPath, wrap(serviceDiscoveryHandler))
	mux.Handle(hostPrefix, wrap(hostHandler))

	tlsConfig, err := p.TLSConfig()
	if err != nil {
		return err
	}

	if p.ReadTimeout < config.Duration(time.Second) {
		p.ReadTimeout = config.Duration(defaultReadTimeout)
	}
	if p.WriteTimeout < config.Duration(time.Second) {
		p.WriteTimeout = config.Duration(defaultWriteTimeout)
	}

	p.server = &http.Server{
		Addr:         p.Listen,
		Handler:      mux,
		TLSConfig:    tlsConfig,
		ReadTimeout:  time.Duration(p.ReadTimeout),
		WriteTimeout: time.Duration(p.WriteTimeout),
	}

	return nil
}

func (p *PrometheusClient) registerDefaultCollectors(registry *prometheus.Registry) error {
	enabled := map[string]bool{"gocollector": true, "process": true}
	for _, c := range p.CollectorsExclude {
		delete(enabled, c)
	}
	if enabled["gocollector"] {
		if err := registry.Register(collectors.NewGoCollector()); err != nil {
			return fmt.Errorf("registering go collector: %w", err)
		}
	}
	if enabled["process"] {
		if err := registry.Register(collectors.NewProcessCollector(collectors.ProcessCollectorOpts{})); err != nil {
			return fmt.Errorf("registering process collector: %w", err)
		}
	}
	return nil
}

func (p *PrometheusClient) newCollector() Collector {
	switch p.MetricVersion {
	case 2:
		return v2.NewCollector(
			time.Duration(p.ExpirationInterval),
			p.StringAsLabel,
			p.ExportTimestamp,
			p.TypeMappings,
			p.NameSanitization,
		)
	default: // 0 and 1 -> v1, same as before
		return v1.NewCollector(
			time.Duration(p.ExpirationInterval),
			p.StringAsLabel,
			p.ExportTimestamp,
			p.TypeMappings,
			p.Log,
			p.NameSanitization,
		)
	}
}

// getOrCreateHost returns the entry for a host, creating it if needed.
// Errors are returned instead of storing a nil collector, which previously
// caused a nil-pointer panic on the next Add().
func (p *PrometheusClient) getOrCreateHost(name string) (*hostEntry, error) {
	p.mu.RLock()
	entry, ok := p.hosts[name]
	p.mu.RUnlock()
	if ok {
		return entry, nil
	}

	p.mu.Lock()
	defer p.mu.Unlock()
	if entry, ok := p.hosts[name]; ok { // created concurrently
		return entry, nil
	}

	registry := prometheus.NewRegistry()
	if name == defaultHostKey {
		registry = p.mainRegistry
	}
	collector := p.newCollector()
	if err := registry.Register(collector); err != nil {
		return nil, fmt.Errorf("registering collector for %q: %w", name, err)
	}

	entry = &hostEntry{
		registry:  registry,
		collector: collector,
		handler:   promhttp.HandlerFor(registry, promhttp.HandlerOpts{ErrorHandling: promhttp.ContinueOnError}),
	}
	p.hosts[name] = entry
	return entry, nil
}

func (p *PrometheusClient) Write(metrics []telegraf.Metric) error {
	if len(metrics) == 0 {
		return nil
	}

	// Group by host first and call Add() ONCE per host per batch.
	// The collectors run Expire() over their whole series set on every Add();
	// calling Add() per single metric (old code) made each flush cost
	// O(batch_size x series_per_host) while holding the collector lock,
	// which blocks scrapes and leads to scrape timeouts -> gaps.
	groups := make(map[string][]telegraf.Metric)
	for _, m := range metrics {
		name, ok := m.GetTag(p.SDTag)
		if !ok || name == "" {
			name = defaultHostKey
		}
		groups[name] = append(groups[name], m)
	}

	now := time.Now()
	var errs []error
	for name, batch := range groups {
		entry, err := p.getOrCreateHost(name)
		if err != nil {
			errs = append(errs, err)
			continue
		}
		if err := entry.collector.Add(batch); err != nil {
			errs = append(errs, fmt.Errorf("adding metrics for %q: %w", name, err))
			continue
		}
		p.mu.Lock()
		entry.lastSeen = now
		p.mu.Unlock()
	}

	p.pruneStaleHosts(now)

	// Errors are logged, not returned: returning an error would make Telegraf
	// retry the whole batch, re-adding metrics for hosts that already succeeded.
	for _, err := range errs {
		p.Log.Error(err)
	}
	return nil
}

// pruneStaleHosts drops hosts that have been silent long enough that all
// their series have already expired. Keeps SD free of empty targets and
// stops memory growth from decommissioned hosts.
func (p *PrometheusClient) pruneStaleHosts(now time.Time) {
	if p.ExpirationInterval <= 0 || now.Sub(p.lastPrune) < pruneCheckInterval {
		return
	}
	p.lastPrune = now // Write() is not called concurrently by Telegraf
	cutoff := now.Add(-pruneFactor * time.Duration(p.ExpirationInterval))

	p.mu.Lock()
	defer p.mu.Unlock()
	for name, entry := range p.hosts {
		if name != defaultHostKey && entry.lastSeen.Before(cutoff) {
			delete(p.hosts, name)
		}
	}
}

func (p *PrometheusClient) listenTCP(host string) (net.Listener, error) {
	if p.server.TLSConfig != nil {
		return tls.Listen("tcp", host, p.server.TLSConfig)
	}
	return net.Listen("tcp", host)
}

func listenVsock(host string) (net.Listener, error) {
	cidStr, portStr, err := net.SplitHostPort(host)
	if err != nil {
		return nil, err
	}
	port, err := strconv.ParseUint(portStr, 10, 32)
	if err != nil {
		return nil, err
	}

	// The documented address carries no CID (vsock://:9273) and binding the
	// local context ID is right for it. An address that does name one had it
	// discarded, so the listener came up on this machine's CID instead and a
	// scraper addressing the configured one never reached it.
	if cidStr == "" {
		return vsock.Listen(uint32(port), nil)
	}

	cid, err := strconv.ParseUint(cidStr, 10, 32)
	if err != nil {
		return nil, fmt.Errorf("failed to parse CID %s: %w", cidStr, err)
	}
	listener, err := vsock.ListenContextID(uint32(cid), uint32(port), nil)
	if err != nil {
		return nil, fmt.Errorf("listening on CID %d failed: %w", cid, err)
	}
	return listener, nil
}

func (p *PrometheusClient) listen() (net.Listener, error) {
	u, err := url.ParseRequestURI(p.Listen)
	if err != nil { // fallback to legacy way
		return p.listenTCP(p.Listen)
	}
	switch strings.ToLower(u.Scheme) {
	case "vsock":
		return listenVsock(u.Host)
	default:
		return p.listenTCP(u.Host)
	}
}

func (p *PrometheusClient) Connect() error {
	listener, err := p.listen()
	if err != nil {
		return err
	}

	scheme := "http"
	if p.server.TLSConfig != nil {
		scheme = "https"
	}

	p.url = &url.URL{Scheme: scheme, Host: listener.Addr().String(), Path: p.Path}
	p.SDurl = &url.URL{Scheme: scheme, Host: listener.Addr().String(), Path: p.SDPath}

	p.Log.Infof("Listening on %s", p.URL())
	p.Log.Infof("Service discovery on %s", p.SDURL())

	p.wg.Go(func() {
		if err := p.server.Serve(listener); err != nil && !errors.Is(err, http.ErrServerClosed) {
			p.Log.Errorf("Server error: %v", err)
		}
	})

	return nil
}

func (p *PrometheusClient) headerHandler(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		for key, secret := range p.HTTPHeaders {
			value, err := secret.Get()
			if err == nil {
				w.Header().Set(key, value.String())
				value.Destroy()
			}
		}
		next.ServeHTTP(w, r)
	})
}

func onAuthError(_ http.ResponseWriter) {}

func onError(rw http.ResponseWriter, code int) {
	http.Error(rw, http.StatusText(code), code)
}

// URL returns the address the plugin is listening on. If not listening
// an empty string is returned.
func (p *PrometheusClient) URL() string {
	if p.url != nil {
		return p.url.String()
	}
	return ""
}

func (p *PrometheusClient) SDURL() string {
	if p.SDurl != nil {
		return p.SDurl.String()
	}
	return ""
}

func (p *PrometheusClient) Close() error {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	err := p.server.Shutdown(ctx)
	p.wg.Wait()
	p.url = nil
	p.SDurl = nil

	// Registries are private to this plugin instance (none are the global
	// default registry), so dropping the references is enough. The old
	// prometheus.Unregister() calls targeted the global registry and did nothing.
	p.mu.Lock()
	p.hosts = make(map[string]*hostEntry)
	p.mu.Unlock()

	return err
}

func init() {
	outputs.Add("prometheus_client", func() telegraf.Output {
		return &PrometheusClient{
			Listen:             defaultListen,
			Path:               defaultPath,
			SDPath:             defaultSDPath,
			SDTag:              defaultSDTag,
			ExpirationInterval: defaultExpirationInterval,
			StringAsLabel:      true,
			NameSanitization:   defaultNameSanitization,
		}
	})
}
