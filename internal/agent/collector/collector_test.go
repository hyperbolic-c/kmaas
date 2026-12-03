package collector

import (
	"os"
	"path/filepath"
	"reflect"
	"testing"
	"time"

	"github.com/sangfor/maas/pkg/api"
)

func writeFile(t *testing.T, path, content string) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		t.Fatalf("mkdir %s: %v", path, err)
	}
	if err := os.WriteFile(path, []byte(content), 0o644); err != nil {
		t.Fatalf("write %s: %v", path, err)
	}
}

func addPCIDevice(t *testing.T, sysfsRoot, addr, vendor, device, class string) {
	t.Helper()
	base := filepath.Join(sysfsRoot, "bus", "pci", "devices", addr)
	writeFile(t, filepath.Join(base, "vendor"), vendor+"\n")
	writeFile(t, filepath.Join(base, "device"), device+"\n")
	writeFile(t, filepath.Join(base, "class"), class+"\n")
}

func TestCollectorHardwareMatrixAndFalsePositiveGuards(t *testing.T) {
	fixedTime := time.Date(2026, 12, 3, 12, 0, 0, 0, time.UTC)

	tests := []struct {
		name         string
		rawArch      string
		cpuInfo      string
		setup        func(t *testing.T, sysfs, dev string)
		wantArch     api.CPUArch
		wantProfiles []string
		wantTotalDev int
	}{
		{
			name:    "x86-nvidia detects 2 NVIDIA 3D controllers",
			rawArch: "amd64",
			cpuInfo: "vendor_id\t: GenuineIntel\nmodel name\t: Intel(R) Xeon(R)\n",
			setup: func(t *testing.T, sysfs, dev string) {
				addPCIDevice(t, sysfs, "0000:17:00.0", "0x10de", "0x20b2", "0x030200")
				addPCIDevice(t, sysfs, "0000:65:00.0", "0x10de", "0x20b2", "0x030200")
				writeFile(t, filepath.Join(dev, "nvidiactl"), "")
				writeFile(t, filepath.Join(dev, "nvidia0"), "")
				writeFile(t, filepath.Join(dev, "nvidia1"), "")
			},
			wantArch:     api.CPUArchX86,
			wantProfiles: []string{"x86-nvidia"},
			wantTotalDev: 2,
		},
		{
			name:    "arm-ascend detects Huawei Ascend NPU and ignores Huawei NIC",
			rawArch: "arm64",
			cpuInfo: "CPU implementer\t: 0x48\nHardware\t: Kunpeng 920\n",
			setup: func(t *testing.T, sysfs, dev string) {
				// Ascend 910B processing accelerator (0x120000)
				addPCIDevice(t, sysfs, "0000:c1:00.0", "0x19e5", "0xd802", "0x120000")
				// Huawei 25GbE NIC (0x020000) - MUST BE IGNORED
				addPCIDevice(t, sysfs, "0000:7d:00.0", "0x19e5", "0x0222", "0x020000")
				writeFile(t, filepath.Join(dev, "davinci_manager"), "")
				writeFile(t, filepath.Join(dev, "davinci0"), "")
			},
			wantArch:     api.CPUArchARM,
			wantProfiles: []string{"arm-ascend"},
			wantTotalDev: 1,
		},
		{
			name:    "arm-iluvatar detects Tianshu GPU on ARM64",
			rawArch: "arm64",
			cpuInfo: "CPU implementer\t: 0x41\n",
			setup: func(t *testing.T, sysfs, dev string) {
				addPCIDevice(t, sysfs, "0000:01:00.0", "0x1e3e", "0x0001", "0x030200")
			},
			wantArch:     api.CPUArchARM,
			wantProfiles: []string{"arm-iluvatar"},
			wantTotalDev: 1,
		},
		{
			name:    "c86-hygon classifies HygonGenuine CPU as c86 and ignores Hygon CPU bridge/PSP",
			rawArch: "amd64",
			cpuInfo: "vendor_id\t: HygonGenuine\nmodel name\t: Hygon C86 7390 32-core Processor\n",
			setup: func(t *testing.T, sysfs, dev string) {
				// Hygon DCU (0x038000 Display controller)
				addPCIDevice(t, sysfs, "0000:08:00.0", "0x1d94", "0x53b7", "0x038000")
				// Hygon CPU root bridge (0x060000) & PSP (0x108000) - MUST BE IGNORED
				addPCIDevice(t, sysfs, "0000:00:00.0", "0x1d94", "0x1450", "0x060000")
				addPCIDevice(t, sysfs, "0000:00:01.0", "0x1d94", "0x1456", "0x108000")
				writeFile(t, filepath.Join(dev, "mkfd"), "")
			},
			wantArch:     api.CPUArchC86,
			wantProfiles: []string{"c86-hygon"},
			wantTotalDev: 1,
		},
		{
			name:    "c86-kunlunxin, c86-iluvatar, and c86-metax heterogeneous detection",
			rawArch: "amd64",
			cpuInfo: "vendor_id\t: HygonGenuine\n",
			setup: func(t *testing.T, sysfs, dev string) {
				addPCIDevice(t, sysfs, "0000:11:00.0", "0x1d22", "0x3684", "0x120000")
				addPCIDevice(t, sysfs, "0000:22:00.0", "0x1e3e", "0x0002", "0x030200")
				addPCIDevice(t, sysfs, "0000:33:00.0", "0x9999", "0x4000", "0x030200")
			},
			wantArch:     api.CPUArchC86,
			wantProfiles: []string{"c86-iluvatar", "c86-kunlunxin", "c86-metax"},
			wantTotalDev: 3,
		},
		{
			name:         "CPU-only node reports empty devices and profiles",
			rawArch:      "amd64",
			cpuInfo:      "vendor_id\t: AuthenticAMD\n",
			setup:        func(t *testing.T, sysfs, dev string) {},
			wantArch:     api.CPUArchX86,
			wantProfiles: []string{},
			wantTotalDev: 0,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			root := t.TempDir()
			procRoot := filepath.Join(root, "proc")
			sysfsRoot := filepath.Join(root, "sys")
			devRoot := filepath.Join(root, "dev")
			etcRoot := filepath.Join(root, "etc")

			writeFile(t, filepath.Join(procRoot, "cpuinfo"), tc.cpuInfo)
			writeFile(t, filepath.Join(procRoot, "sys", "kernel", "osrelease"), "6.6.0-kmaas\n")
			writeFile(t, filepath.Join(etcRoot, "os-release"), `PRETTY_NAME="Ubuntu 24.04 LTS"`+"\n")
			_ = os.MkdirAll(devRoot, 0o755)
			tc.setup(t, sysfsRoot, devRoot)

			c := New(Config{
				ClusterID: "gpu-cluster-1",
				NodeName:  "test-node",
				ProcRoot:  procRoot,
				SysfsRoot: sysfsRoot,
				DevRoot:   devRoot,
				EtcRoot:   etcRoot,
				RawArch:   tc.rawArch,
				Clock:     func() time.Time { return fixedTime },
			})

			rep, err := c.Collect()
			if err != nil {
				t.Fatalf("Collect() error: %v", err)
			}
			if rep.Arch != tc.wantArch {
				t.Fatalf("expected arch %q, got %q", tc.wantArch, rep.Arch)
			}
			if !reflect.DeepEqual(rep.ProfileKeys(), tc.wantProfiles) {
				t.Fatalf("expected profiles %v, got %v", tc.wantProfiles, rep.ProfileKeys())
			}
			total := 0
			for _, d := range rep.Devices {
				total += d.Count
			}
			if total != tc.wantTotalDev {
				t.Fatalf("expected total device count %d, got %d (devices=%+v)", tc.wantTotalDev, total, rep.Devices)
			}
			if rep.OSPrettyName != "Ubuntu 24.04 LTS" || rep.KernelVersion != "6.6.0-kmaas" {
				t.Fatalf("unexpected OS/kernel metadata: os=%q kernel=%q", rep.OSPrettyName, rep.KernelVersion)
			}
		})
	}
}
