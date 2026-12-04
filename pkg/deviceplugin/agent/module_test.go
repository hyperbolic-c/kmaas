package agent

import (
	"context"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/sangfor/maas/pkg/api"
	"github.com/sangfor/maas/pkg/deviceplugin"
)

type fakeSink struct {
	mu      sync.Mutex
	reports []api.NodeHardwareReport
}

func (f *fakeSink) Report(_ context.Context, r api.NodeHardwareReport) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.reports = append(f.reports, r)
	return nil
}

func (f *fakeSink) count() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return len(f.reports)
}

func TestAgentModuleOnDemandCollectAndPeriodicStart(t *testing.T) {
	root := t.TempDir()
	procRoot := filepath.Join(root, "proc")
	sysfsRoot := filepath.Join(root, "sys")
	devRoot := filepath.Join(root, "dev")
	etcRoot := filepath.Join(root, "etc")
	_ = os.MkdirAll(filepath.Join(procRoot, "sys", "kernel"), 0o755)
	_ = os.MkdirAll(filepath.Join(sysfsRoot, "bus", "pci", "devices", "0000:08:00.0"), 0o755)
	_ = os.MkdirAll(devRoot, 0o755)
	_ = os.MkdirAll(etcRoot, 0o755)

	_ = os.WriteFile(filepath.Join(procRoot, "cpuinfo"), []byte("vendor_id\t: HygonGenuine\nmodel name\t: Hygon C86\n"), 0o644)
	_ = os.WriteFile(filepath.Join(procRoot, "sys", "kernel", "osrelease"), []byte("6.6.0-test\n"), 0o644)
	_ = os.WriteFile(filepath.Join(etcRoot, "os-release"), []byte("PRETTY_NAME=\"Test Linux\"\n"), 0o644)
	_ = os.WriteFile(filepath.Join(sysfsRoot, "bus", "pci", "devices", "0000:08:00.0", "vendor"), []byte("0x1d94\n"), 0o644)
	_ = os.WriteFile(filepath.Join(sysfsRoot, "bus", "pci", "devices", "0000:08:00.0", "device"), []byte("0x53b7\n"), 0o644)
	_ = os.WriteFile(filepath.Join(sysfsRoot, "bus", "pci", "devices", "0000:08:00.0", "class"), []byte("0x038000\n"), 0o644)

	// 1. On-demand embedded mode (no Sink needed).
	modNoSink, err := NewModule(Options{
		ClusterID: "c1",
		NodeName:  "c86-node-1",
		ProcRoot:  procRoot,
		SysfsRoot: sysfsRoot,
		DevRoot:   devRoot,
		EtcRoot:   etcRoot,
		RawArch:   "amd64",
		Logger:    deviceplugin.NopLogger{},
	})
	if err != nil {
		t.Fatalf("NewModule: %v", err)
	}
	hw, err := modNoSink.Collect(context.Background())
	if err != nil {
		t.Fatalf("Collect: %v", err)
	}
	if hw.Arch != api.CPUArchC86 || len(hw.Devices) != 1 || hw.Devices[0].Vendor != api.VendorHygon {
		t.Fatalf("unexpected collected hardware: %+v", hw)
	}
	if err := modNoSink.ReportOnce(context.Background()); err == nil {
		t.Fatal("expected error when ReportOnce called without Sink")
	}

	// 2. Periodic mode with Sink.
	sink := &fakeSink{}
	modPeriodic, err := NewModule(Options{
		ClusterID:      "c1",
		NodeName:       "c86-node-1",
		ProcRoot:       procRoot,
		SysfsRoot:      sysfsRoot,
		DevRoot:        devRoot,
		EtcRoot:        etcRoot,
		RawArch:        "amd64",
		ReportInterval: 20 * time.Millisecond,
		Sink:           sink,
		Logger:         deviceplugin.NopLogger{},
	})
	if err != nil {
		t.Fatalf("NewModule periodic: %v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- modPeriodic.Start(ctx) }()

	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) && sink.count() < 2 {
		time.Sleep(15 * time.Millisecond)
	}
	cancel()
	if err := <-done; err != nil {
		t.Fatalf("Start returned error: %v", err)
	}
	if sink.count() < 2 {
		t.Fatalf("expected at least 2 periodic reports, got %d", sink.count())
	}
	if h := modPeriodic.Health(); !h.Healthy || !h.Ready {
		t.Fatalf("expected healthy & ready agent module, got %+v", h)
	}
}

type customProbe struct {
	name    string
	devices []api.AcceleratorDevice
}

func (p customProbe) Name() string { return p.name }
func (p customProbe) Probe(_ context.Context, _ HostEnv) ([]api.AcceleratorDevice, error) {
	return p.devices, nil
}

func TestAgentModuleExtraDeviceProbes(t *testing.T) {
	root := t.TempDir()
	procRoot := filepath.Join(root, "proc")
	sysfsRoot := filepath.Join(root, "sys")
	devRoot := filepath.Join(root, "dev")
	etcRoot := filepath.Join(root, "etc")
	_ = os.MkdirAll(filepath.Join(procRoot, "sys", "kernel"), 0o755)
	_ = os.MkdirAll(filepath.Join(sysfsRoot, "bus", "pci", "devices", "0000:08:00.0"), 0o755)
	_ = os.MkdirAll(devRoot, 0o755)
	_ = os.MkdirAll(etcRoot, 0o755)
	_ = os.WriteFile(filepath.Join(procRoot, "cpuinfo"), []byte("vendor_id\t: HygonGenuine\n"), 0o644)
	_ = os.WriteFile(filepath.Join(sysfsRoot, "bus", "pci", "devices", "0000:08:00.0", "vendor"), []byte("0x1d94\n"), 0o644)
	_ = os.WriteFile(filepath.Join(sysfsRoot, "bus", "pci", "devices", "0000:08:00.0", "device"), []byte("0x53b7\n"), 0o644)
	_ = os.WriteFile(filepath.Join(sysfsRoot, "bus", "pci", "devices", "0000:08:00.0", "class"), []byte("0x038000\n"), 0o644)

	mod, err := NewModule(Options{
		ClusterID: "c1",
		NodeName:  "c86-node-2",
		ProcRoot:  procRoot,
		SysfsRoot: sysfsRoot,
		DevRoot:   devRoot,
		EtcRoot:   etcRoot,
		RawArch:   "amd64",
		ExtraProbes: []DeviceProbe{
			customProbe{
				name: "hygon-smi-enricher",
				devices: []api.AcceleratorDevice{
					{Vendor: api.VendorHygon, PCIAddress: "0000:08:00.0", Model: "DCU-K100", DriverVersion: "6.2.1", Count: 1},
					{Vendor: api.AcceleratorVendor("cambricon"), Model: "MLU370", Count: 2},
				},
			},
		},
		Logger: deviceplugin.NopLogger{},
	})
	if err != nil {
		t.Fatalf("NewModule: %v", err)
	}

	hw, err := mod.Collect(context.Background())
	if err != nil {
		t.Fatalf("Collect: %v", err)
	}
	if len(hw.Devices) != 2 {
		t.Fatalf("expected 2 merged devices, got %+v", hw.Devices)
	}
	if hw.Devices[0].Model != "DCU-K100" || hw.Devices[0].DriverVersion != "6.2.1" {
		t.Fatalf("expected existing Hygon device enriched, got %+v", hw.Devices[0])
	}
	if hw.Devices[1].Vendor != api.AcceleratorVendor("cambricon") || hw.Devices[1].Count != 2 {
		t.Fatalf("expected custom vendor discovered, got %+v", hw.Devices[1])
	}
}
