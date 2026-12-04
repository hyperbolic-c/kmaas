package agent

import (
	"context"
	"errors"
	"fmt"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/sangfor/maas/internal/agent/collector"
	"github.com/sangfor/maas/pkg/api"
	"github.com/sangfor/maas/pkg/deviceplugin"
)

const defaultReportInterval = 60 * time.Second

// Options configures the pluggable node-side device-plugin agent module.
type Options struct {
	ClusterID         string
	NodeName          string
	ProcRoot          string
	SysfsRoot         string
	DevRoot           string
	EtcRoot           string
	OSReleasePath     string
	RawArch           string
	ArchOverride      api.CPUArch
	RequireCharDevice *bool
	ReportInterval    time.Duration

	// Collector optionally overrides the default Linux sysfs/procfs/devfs collector.
	Collector HardwareCollector
	// ExtraProbes optionally registers additional accelerator discovery/enrichment probes
	// executed after the base Collector on every Collect(ctx) call.
	ExtraProbes []DeviceProbe
	// Sink is optional: omit when the host maas-agent calls Collect(ctx) directly in its own loop.
	Sink   HardwareReportSink
	Logger deviceplugin.Logger
	Clock  func() time.Time
}

type linuxCollectorAdapter struct {
	c *collector.Collector
}

func (a linuxCollectorAdapter) Collect(_ context.Context) (api.NodeHardwareReport, error) {
	return a.c.Collect()
}

// Module is the pluggable maas-agent module providing host accelerator hardware collection
// and optional periodic reporting through any HardwareReportSink.
type Module struct {
	opts      Options
	collector HardwareCollector
	sink      HardwareReportSink
	logger    deviceplugin.Logger
	clock     func() time.Time

	ready atomic.Bool

	mu            sync.RWMutex
	lastReport    *api.NodeHardwareReport
	lastError     string
	lastAttemptAt time.Time
}

// NewModule validates opts and constructs a pluggable agent Module.
func NewModule(opts Options) (*Module, error) {
	nodeName := strings.TrimSpace(opts.NodeName)
	if nodeName == "" {
		if h, err := os.Hostname(); err == nil {
			nodeName = strings.TrimSpace(h)
		}
	}
	if nodeName == "" {
		return nil, errors.New("agent nodeName is required")
	}
	opts.NodeName = nodeName

	if opts.ArchOverride != "" && !opts.ArchOverride.IsValid() {
		return nil, fmt.Errorf("invalid archOverride %q: must be x86, arm, or c86", opts.ArchOverride)
	}
	if opts.ReportInterval <= 0 {
		opts.ReportInterval = defaultReportInterval
	}

	clock := opts.Clock
	if clock == nil {
		clock = func() time.Time { return time.Now().UTC() }
	}

	if opts.ProcRoot == "" {
		opts.ProcRoot = "/proc"
	}
	if opts.SysfsRoot == "" {
		opts.SysfsRoot = "/sys"
	}
	if opts.DevRoot == "" {
		opts.DevRoot = "/dev"
	}
	if opts.EtcRoot == "" {
		opts.EtcRoot = "/etc"
	}

	col := opts.Collector
	if col == nil {
		col = linuxCollectorAdapter{
			c: collector.New(collector.Config{
				ClusterID:         opts.ClusterID,
				NodeName:          opts.NodeName,
				ProcRoot:          opts.ProcRoot,
				SysfsRoot:         opts.SysfsRoot,
				DevRoot:           opts.DevRoot,
				EtcRoot:           opts.EtcRoot,
				OSReleasePath:     opts.OSReleasePath,
				RawArch:           opts.RawArch,
				ArchOverride:      opts.ArchOverride,
				RequireCharDevice: opts.RequireCharDevice,
				Clock:             clock,
			}),
		}
	}

	return &Module{
		opts:      opts,
		collector: col,
		sink:      opts.Sink,
		logger:    deviceplugin.EnsureLogger(opts.Logger, "[device-plugin-agent]"),
		clock:     clock,
	}, nil
}

// Name returns the stable module identifier.
func (m *Module) Name() string {
	return "device-plugin-agent"
}

// Collect inspects the local host and returns a validated NodeHardwareReport.
// Host maas-agent implementations with an existing reporting channel can call Collect directly.
func (m *Module) Collect(ctx context.Context) (api.NodeHardwareReport, error) {
	report, err := m.collector.Collect(ctx)
	if err != nil {
		m.mu.Lock()
		m.lastAttemptAt = m.clock()
		m.lastError = err.Error()
		m.mu.Unlock()
		return api.NodeHardwareReport{}, err
	}

	if len(m.opts.ExtraProbes) > 0 {
		env := HostEnv{
			ProcRoot:  m.opts.ProcRoot,
			SysfsRoot: m.opts.SysfsRoot,
			DevRoot:   m.opts.DevRoot,
			EtcRoot:   m.opts.EtcRoot,
			Arch:      report.Arch,
		}
		for _, probe := range m.opts.ExtraProbes {
			if probe == nil {
				continue
			}
			extra, pErr := probe.Probe(ctx, env)
			if pErr != nil {
				m.logger.Warnf("extra hardware probe %q failed (continuing): %v", probe.Name(), pErr)
				continue
			}
			report.Devices = mergeProbedDevices(report.Devices, extra)
		}
		if err := report.Validate(); err != nil {
			m.mu.Lock()
			m.lastAttemptAt = m.clock()
			m.lastError = err.Error()
			m.mu.Unlock()
			return api.NodeHardwareReport{}, err
		}
	}

	m.mu.Lock()
	m.lastAttemptAt = m.clock()
	cp := report
	m.lastReport = &cp
	m.lastError = ""
	m.mu.Unlock()
	return report, nil
}

func mergeProbedDevices(base, extra []api.AcceleratorDevice) []api.AcceleratorDevice {
	if len(extra) == 0 {
		return base
	}
	out := append([]api.AcceleratorDevice(nil), base...)
	for _, e := range extra {
		matched := false
		for i := range out {
			if out[i].Vendor == e.Vendor &&
				(e.PCIAddress != "" && out[i].PCIAddress == e.PCIAddress ||
					e.PCIDeviceID != "" && out[i].PCIDeviceID == e.PCIDeviceID) {
				if e.Model != "" {
					out[i].Model = e.Model
				}
				if e.DriverVersion != "" {
					out[i].DriverVersion = e.DriverVersion
				}
				if e.Count > out[i].Count {
					out[i].Count = e.Count
				}
				matched = true
				break
			}
		}
		if !matched {
			out = append(out, e)
		}
	}
	return out
}

// ReportOnce collects the current host hardware snapshot and delivers it via the configured Sink.
func (m *Module) ReportOnce(ctx context.Context) error {
	if m.sink == nil {
		return errors.New("agent HardwareReportSink is not configured")
	}
	report, err := m.Collect(ctx)
	if err != nil {
		return err
	}
	m.logger.Infof("reporting hardware for node=%q arch=%s profiles=%v devices=%d",
		report.NodeName, report.Arch, report.ProfileKeys(), len(report.Devices))
	if err := m.sink.Report(ctx, report); err != nil {
		m.mu.Lock()
		m.lastError = err.Error()
		m.lastAttemptAt = m.clock()
		m.mu.Unlock()
		return err
	}
	return nil
}

// Start runs the periodic hardware collection and reporting loop until ctx is cancelled.
// When Sink is nil, Start marks the module ready and waits for ctx cancellation so host
// frameworks can manage lifecycle uniformly while calling Collect(ctx) on demand.
func (m *Module) Start(ctx context.Context) error {
	m.ready.Store(true)
	if m.sink == nil {
		<-ctx.Done()
		return nil
	}

	if err := m.ReportOnce(ctx); err != nil {
		m.logger.Warnf("initial hardware report failed (will retry): %v", err)
	}

	ticker := time.NewTicker(m.opts.ReportInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			m.logger.Infof("shutting down")
			return nil
		case <-ticker.C:
			if err := m.ReportOnce(ctx); err != nil {
				m.logger.Warnf("periodic hardware report failed: %v", err)
			}
		}
	}
}

// Ready reports whether the agent module has been started.
func (m *Module) Ready() bool {
	return m.ready.Load()
}

// Health returns a health snapshot of the agent module.
func (m *Module) Health() deviceplugin.HealthStatus {
	m.mu.RLock()
	lastErr := m.lastError
	lastAt := m.lastAttemptAt
	m.mu.RUnlock()

	healthy := lastErr == ""
	msg := "ok"
	if lastErr != "" {
		msg = lastErr
	}
	return deviceplugin.HealthStatus{
		Module:    m.Name(),
		Healthy:   healthy,
		Ready:     m.Ready(),
		Message:   msg,
		UpdatedAt: lastAt,
	}
}
