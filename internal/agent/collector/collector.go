package collector

import (
	"bufio"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"sort"
	"strings"
	"time"

	"github.com/sangfor/maas/pkg/api"
)

const (
	PCIVendorNVIDIA    = "0x10de"
	PCIVendorAscend    = "0x19e5"
	PCIVendorHygon     = "0x1d94"
	PCIVendorKunlunxin = "0x1d22"
	PCIVendorIluvatar  = "0x1e3e"
	PCIVendorMetaX     = "0x9999"
)

var pciVendorMap = map[string]api.AcceleratorVendor{
	PCIVendorNVIDIA:    api.VendorNVIDIA,
	PCIVendorAscend:    api.VendorAscend,
	PCIVendorHygon:     api.VendorHygon,
	PCIVendorKunlunxin: api.VendorKunlunxin,
	PCIVendorIluvatar:  api.VendorIluvatar,
	PCIVendorMetaX:     api.VendorMetaX,
}

// Config configures host paths and optional overrides for hardware collection.
type Config struct {
	ClusterID    string
	NodeName     string
	ProcRoot     string
	SysfsRoot    string
	DevRoot      string
	EtcRoot      string
	RawArch      string
	ArchOverride api.CPUArch
	Clock        func() time.Time
}

// Collector inspects Linux procfs, sysfs PCI bus, and /dev entries to produce a NodeHardwareReport.
type Collector struct {
	cfg Config
	now func() time.Time
}

// New constructs a Collector with standard Linux defaults.
func New(cfg Config) *Collector {
	if strings.TrimSpace(cfg.ProcRoot) == "" {
		cfg.ProcRoot = "/proc"
	}
	if strings.TrimSpace(cfg.SysfsRoot) == "" {
		cfg.SysfsRoot = "/sys"
	}
	if strings.TrimSpace(cfg.DevRoot) == "" {
		cfg.DevRoot = "/dev"
	}
	if strings.TrimSpace(cfg.EtcRoot) == "" {
		cfg.EtcRoot = "/etc"
	}
	if strings.TrimSpace(cfg.RawArch) == "" {
		cfg.RawArch = runtime.GOARCH
	}
	clock := cfg.Clock
	if clock == nil {
		clock = func() time.Time { return time.Now().UTC() }
	}
	return &Collector{cfg: cfg, now: clock}
}

// Collect gathers CPU architecture, OS/kernel metadata, and accelerator devices on the current node.
func (c *Collector) Collect() (api.NodeHardwareReport, error) {
	cpuVendor, cpuModel := c.readCPUInfo()
	arch, err := c.resolveArch(cpuVendor, cpuModel)
	if err != nil {
		return api.NodeHardwareReport{}, err
	}

	devNodesByVendor := c.scanDevNodes()
	devices := c.scanPCIDevices(devNodesByVendor)
	devices = mergeDevFallbackDevices(devices, devNodesByVendor)

	rep := api.NodeHardwareReport{
		ClusterID:     c.cfg.ClusterID,
		NodeName:      c.cfg.NodeName,
		Arch:          arch,
		RawArch:       c.cfg.RawArch,
		CPUVendor:     cpuVendor,
		CPUModel:      cpuModel,
		OSPrettyName:  c.readOSPrettyName(),
		KernelVersion: c.readKernelVersion(),
		Devices:       devices,
		ReportedAt:    c.now(),
	}
	if err := rep.Validate(); err != nil {
		return api.NodeHardwareReport{}, err
	}
	return rep, nil
}

func (c *Collector) resolveArch(cpuVendor, cpuModel string) (api.CPUArch, error) {
	if c.cfg.ArchOverride != "" {
		if !c.cfg.ArchOverride.IsValid() {
			return "", fmt.Errorf("invalid arch override %q", c.cfg.ArchOverride)
		}
		return c.cfg.ArchOverride, nil
	}

	switch strings.ToLower(strings.TrimSpace(c.cfg.RawArch)) {
	case "arm64", "aarch64":
		return api.CPUArchARM, nil
	case "amd64", "x86_64":
		if strings.EqualFold(strings.TrimSpace(cpuVendor), "HygonGenuine") ||
			strings.Contains(strings.ToLower(cpuModel), "hygon") {
			return api.CPUArchC86, nil
		}
		return api.CPUArchX86, nil
	default:
		return "", fmt.Errorf("unsupported CPU architecture %q", c.cfg.RawArch)
	}
}

func (c *Collector) readCPUInfo() (vendor, model string) {
	f, err := os.Open(filepath.Join(c.cfg.ProcRoot, "cpuinfo"))
	if err != nil {
		return "", ""
	}
	defer f.Close()

	scanner := bufio.NewScanner(f)
	for scanner.Scan() {
		line := scanner.Text()
		key, val, ok := strings.Cut(line, ":")
		if !ok {
			continue
		}
		key = strings.ToLower(strings.TrimSpace(key))
		val = strings.TrimSpace(val)
		switch key {
		case "vendor_id", "cpu implementer":
			if vendor == "" {
				vendor = val
			}
		case "model name", "hardware":
			if model == "" {
				model = val
			}
		}
		if vendor != "" && model != "" {
			break
		}
	}
	return vendor, model
}

func (c *Collector) readOSPrettyName() string {
	f, err := os.Open(filepath.Join(c.cfg.EtcRoot, "os-release"))
	if err != nil {
		return ""
	}
	defer f.Close()

	scanner := bufio.NewScanner(f)
	for scanner.Scan() {
		line := strings.TrimSpace(scanner.Text())
		if strings.HasPrefix(line, "PRETTY_NAME=") {
			return strings.Trim(strings.TrimPrefix(line, "PRETTY_NAME="), `"'`)
		}
	}
	return ""
}

func (c *Collector) readKernelVersion() string {
	raw, err := os.ReadFile(filepath.Join(c.cfg.ProcRoot, "sys", "kernel", "osrelease"))
	if err == nil {
		return strings.TrimSpace(string(raw))
	}
	return ""
}

func (c *Collector) scanPCIDevices(devNodesByVendor map[api.AcceleratorVendor][]string) []api.AcceleratorDevice {
	pciDir := filepath.Join(c.cfg.SysfsRoot, "bus", "pci", "devices")
	entries, err := os.ReadDir(pciDir)
	if err != nil {
		return nil
	}

	type groupKey struct {
		vendor      api.AcceleratorVendor
		pciVendorID string
		pciDeviceID string
		pciClass    string
	}
	grouped := make(map[groupKey]*api.AcceleratorDevice)

	for _, entry := range entries {
		addr := entry.Name()
		devPath := filepath.Join(pciDir, addr)
		vendorHex := readTrimmedLower(filepath.Join(devPath, "vendor"))
		classHex := readTrimmedLower(filepath.Join(devPath, "class"))
		deviceHex := readTrimmedLower(filepath.Join(devPath, "device"))

		vendor, ok := pciVendorMap[vendorHex]
		if !ok {
			continue
		}
		if !isAcceleratorPCIClass(classHex) {
			continue
		}

		k := groupKey{
			vendor:      vendor,
			pciVendorID: vendorHex,
			pciDeviceID: deviceHex,
			pciClass:    classHex,
		}
		if existing, exists := grouped[k]; exists {
			existing.Count++
			if addr < existing.PCIAddress {
				existing.PCIAddress = addr
			}
			continue
		}
		var devNodes []string
		if nodes := devNodesByVendor[vendor]; len(nodes) > 0 {
			devNodes = append([]string(nil), nodes...)
		}
		grouped[k] = &api.AcceleratorDevice{
			Vendor:      vendor,
			PCIVendorID: vendorHex,
			PCIDeviceID: deviceHex,
			PCIClass:    classHex,
			PCIAddress:  addr,
			Count:       1,
			DeviceNodes: devNodes,
		}
	}

	out := make([]api.AcceleratorDevice, 0, len(grouped))
	for _, dev := range grouped {
		out = append(out, *dev)
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].Vendor != out[j].Vendor {
			return out[i].Vendor < out[j].Vendor
		}
		if out[i].PCIDeviceID != out[j].PCIDeviceID {
			return out[i].PCIDeviceID < out[j].PCIDeviceID
		}
		return out[i].PCIAddress < out[j].PCIAddress
	})
	return out
}

// isAcceleratorPCIClass accepts PCI Display controllers (0x03xxxx: VGA/3D/Display)
// and Processing accelerators (0x12xxxx), filtering out NICs (0x02), storage (0x01),
// bridges (0x06), and CPU security/PSP devices (0x10) sharing the same vendor ID.
func isAcceleratorPCIClass(classHex string) bool {
	return strings.HasPrefix(classHex, "0x03") || strings.HasPrefix(classHex, "0x12")
}

func (c *Collector) scanDevNodes() map[api.AcceleratorVendor][]string {
	entries, err := os.ReadDir(c.cfg.DevRoot)
	if err != nil {
		return nil
	}

	out := make(map[api.AcceleratorVendor][]string)
	for _, e := range entries {
		name := e.Name()
		full := filepath.Join("/dev", name)
		switch {
		case name == "nvidiactl" || isIndexedDevice(name, "nvidia"):
			out[api.VendorNVIDIA] = append(out[api.VendorNVIDIA], full)
		case name == "davinci_manager" || isIndexedDevice(name, "davinci"):
			out[api.VendorAscend] = append(out[api.VendorAscend], full)
		case name == "mkfd":
			out[api.VendorHygon] = append(out[api.VendorHygon], full)
		case name == "xpuctrl" || isIndexedDevice(name, "xpu"):
			out[api.VendorKunlunxin] = append(out[api.VendorKunlunxin], full)
		case isIndexedDevice(name, "iluvatar"):
			out[api.VendorIluvatar] = append(out[api.VendorIluvatar], full)
		case name == "mxcd" || isIndexedDevice(name, "maca") || isIndexedDevice(name, "metax"):
			out[api.VendorMetaX] = append(out[api.VendorMetaX], full)
		}
	}
	for v := range out {
		sort.Strings(out[v])
	}
	return out
}

func mergeDevFallbackDevices(pciDevices []api.AcceleratorDevice, devNodes map[api.AcceleratorVendor][]string) []api.AcceleratorDevice {
	if len(devNodes) == 0 {
		return pciDevices
	}
	seenVendor := make(map[api.AcceleratorVendor]struct{}, len(pciDevices))
	for _, d := range pciDevices {
		seenVendor[d.Vendor] = struct{}{}
	}
	out := append([]api.AcceleratorDevice(nil), pciDevices...)
	for vendor, nodes := range devNodes {
		if _, ok := seenVendor[vendor]; ok {
			continue
		}
		cardCount := countIndexedCards(nodes, vendor)
		if cardCount == 0 {
			continue
		}
		out = append(out, api.AcceleratorDevice{
			Vendor:      vendor,
			Count:       cardCount,
			DeviceNodes: append([]string(nil), nodes...),
		})
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].Vendor != out[j].Vendor {
			return out[i].Vendor < out[j].Vendor
		}
		return out[i].PCIDeviceID < out[j].PCIDeviceID
	})
	return out
}

func countIndexedCards(nodes []string, vendor api.AcceleratorVendor) int {
	prefix := ""
	switch vendor {
	case api.VendorNVIDIA:
		prefix = "nvidia"
	case api.VendorAscend:
		prefix = "davinci"
	case api.VendorKunlunxin:
		prefix = "xpu"
	case api.VendorIluvatar:
		prefix = "iluvatar"
	case api.VendorMetaX:
		prefix = "maca"
	default:
		return 0
	}
	count := 0
	for _, n := range nodes {
		base := filepath.Base(n)
		if isIndexedDevice(base, prefix) || (vendor == api.VendorMetaX && isIndexedDevice(base, "metax")) {
			count++
		}
	}
	return count
}

func isIndexedDevice(name, prefix string) bool {
	if !strings.HasPrefix(name, prefix) || len(name) <= len(prefix) {
		return false
	}
	for _, r := range name[len(prefix):] {
		if r < '0' || r > '9' {
			return false
		}
	}
	return true
}

func readTrimmedLower(path string) string {
	raw, err := os.ReadFile(path)
	if err != nil {
		return ""
	}
	return strings.ToLower(strings.TrimSpace(string(raw)))
}
