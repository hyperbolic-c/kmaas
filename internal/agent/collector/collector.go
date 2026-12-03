package collector

import (
	"bufio"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"sort"
	"strings"
	"sync/atomic"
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

// Known Huawei HiBMC onboard VGA PCI device IDs (drivers/gpu/drm/hisilicon/hibmc)
// which share vendor 0x19e5 and class 0x030000 and must NEVER be classified as Ascend NPUs.
var huaweiBMCDeviceIDs = map[string]struct{}{
	"0x1710": {},
	"0x1711": {},
}

// Known Huawei Ascend NPU PCI device IDs (310/310P/910/910B/910C families).
var huaweiAscendDeviceIDs = map[string]struct{}{
	"0xd100": {},
	"0xd105": {},
	"0xd500": {},
	"0xd801": {},
	"0xd802": {},
	"0xd803": {},
}

// Config configures host paths and optional overrides for hardware collection.
type Config struct {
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
	Clock             func() time.Time
}

// Collector inspects Linux procfs, sysfs PCI bus, and /dev entries to produce a NodeHardwareReport.
type Collector struct {
	cfg Config
	now func() time.Time
	seq atomic.Uint64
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
// Read/permission errors on required host files are surfaced as errors rather than silently emitting
// an incomplete empty report that could strip valid node labels.
func (c *Collector) Collect() (api.NodeHardwareReport, error) {
	cpuVendor, cpuModel, cpuErr := c.readCPUInfo()
	arch, err := c.resolveArch(cpuVendor, cpuModel, cpuErr)
	if err != nil {
		return api.NodeHardwareReport{}, err
	}

	devNodesByVendor, devErr := c.scanDevNodes()
	devices, pciAvailable, err := c.scanPCIDevices(devNodesByVendor)
	if err != nil {
		return api.NodeHardwareReport{}, err
	}
	if !pciAvailable {
		if devErr != nil {
			return api.NodeHardwareReport{}, fmt.Errorf("neither PCI sysfs nor devfs could be enumerated: %w", devErr)
		}
		// Only fall back to /dev enumeration when PCI sysfs is absent; never merge stale
		// /dev nodes when PCI sysfs was cleanly enumerated (prevents ghost unplugged cards).
		devices = buildDevFallbackDevices(devNodesByVendor)
	}

	rep := api.NodeHardwareReport{
		ClusterID:     c.cfg.ClusterID,
		NodeName:      c.cfg.NodeName,
		ReportSeq:     c.seq.Add(1),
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

func (c *Collector) resolveArch(cpuVendor, cpuModel string, cpuErr error) (api.CPUArch, error) {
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
		// On amd64/x86_64, /proc/cpuinfo is required to reliably distinguish Hygon (c86) from x86.
		if cpuErr != nil {
			return "", fmt.Errorf("cannot classify x86 vs c86 without readable cpuinfo: %w", cpuErr)
		}
		if strings.EqualFold(strings.TrimSpace(cpuVendor), "HygonGenuine") ||
			strings.Contains(strings.ToLower(cpuModel), "hygon") {
			return api.CPUArchC86, nil
		}
		return api.CPUArchX86, nil
	default:
		return "", fmt.Errorf("unsupported CPU architecture %q", c.cfg.RawArch)
	}
}

func (c *Collector) readCPUInfo() (vendor, model string, err error) {
	f, err := os.Open(filepath.Join(c.cfg.ProcRoot, "cpuinfo"))
	if err != nil {
		return "", "", err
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
	if scanErr := scanner.Err(); scanErr != nil {
		return "", "", scanErr
	}
	return vendor, model, nil
}

func (c *Collector) readOSPrettyName() string {
	paths := []string{}
	if strings.TrimSpace(c.cfg.OSReleasePath) != "" {
		paths = append(paths, c.cfg.OSReleasePath)
	}
	paths = append(paths,
		filepath.Join(c.cfg.EtcRoot, "os-release"),
		"/usr/lib/os-release",
	)
	for _, p := range paths {
		f, err := os.Open(p)
		if err != nil {
			continue
		}
		scanner := bufio.NewScanner(f)
		for scanner.Scan() {
			line := strings.TrimSpace(scanner.Text())
			if strings.HasPrefix(line, "PRETTY_NAME=") {
				_ = f.Close()
				return strings.Trim(strings.TrimPrefix(line, "PRETTY_NAME="), `"'`)
			}
		}
		_ = f.Close()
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

func (c *Collector) scanPCIDevices(devNodesByVendor map[api.AcceleratorVendor][]string) ([]api.AcceleratorDevice, bool, error) {
	pciDir := filepath.Join(c.cfg.SysfsRoot, "bus", "pci", "devices")
	entries, err := os.ReadDir(pciDir)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil, false, nil
		}
		return nil, false, fmt.Errorf("read PCI sysfs directory %s: %w", pciDir, err)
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
		vendorHex, vErr := readTrimmedLower(filepath.Join(devPath, "vendor"))
		if vErr != nil {
			if errors.Is(vErr, os.ErrNotExist) {
				continue
			}
			return nil, true, fmt.Errorf("read PCI vendor for %s: %w", addr, vErr)
		}
		classHex, cErr := readTrimmedLower(filepath.Join(devPath, "class"))
		if cErr != nil {
			if errors.Is(cErr, os.ErrNotExist) {
				continue
			}
			return nil, true, fmt.Errorf("read PCI class for %s: %w", addr, cErr)
		}
		deviceHex, _ := readTrimmedLower(filepath.Join(devPath, "device"))

		vendor, ok := classifyPCIAccelerator(vendorHex, deviceHex, classHex)
		if !ok {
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
	return out, true, nil
}

// classifyPCIAccelerator applies vendor-specific PCI device ID and class rules to avoid
// both false positives (e.g., Huawei 19e5:1711 HiBMC VGA, Huawei NICs, Hygon CPU bridges/PSP)
// and false negatives (e.g., driverless Kunlunxin cards exposing PCI class 0x0780xx).
func classifyPCIAccelerator(vendorHex, deviceHex, classHex string) (api.AcceleratorVendor, bool) {
	vendor, ok := pciVendorMap[vendorHex]
	if !ok {
		return "", false
	}

	switch vendor {
	case api.VendorAscend:
		// Never match Huawei HiBMC onboard VGA (19e5:1710 / 19e5:1711).
		if _, isBMC := huaweiBMCDeviceIDs[deviceHex]; isBMC {
			return "", false
		}
		if strings.HasPrefix(classHex, "0x12") {
			return api.VendorAscend, true
		}
		if _, knownAscend := huaweiAscendDeviceIDs[deviceHex]; knownAscend {
			return api.VendorAscend, true
		}
		return "", false

	case api.VendorKunlunxin:
		// Kunlunxin XPU boards can report 0x12xxxx (processing accelerator), 0x03xxxx,
		// or 0x0780xx (other communication controller on some R200/R300 SKUs prior to driver load).
		if strings.HasPrefix(classHex, "0x12") ||
			strings.HasPrefix(classHex, "0x03") ||
			strings.HasPrefix(classHex, "0x0780") {
			return api.VendorKunlunxin, true
		}
		return "", false

	default:
		// NVIDIA, Hygon DCU, Iluvatar, MetaX: Display/3D (0x03xxxx) or Processing accelerator (0x12xxxx).
		if strings.HasPrefix(classHex, "0x03") || strings.HasPrefix(classHex, "0x12") {
			return vendor, true
		}
		return "", false
	}
}

func (c *Collector) requireCharDevice() bool {
	if c.cfg.RequireCharDevice == nil {
		return true
	}
	return *c.cfg.RequireCharDevice
}

func (c *Collector) scanDevNodes() (map[api.AcceleratorVendor][]string, error) {
	entries, err := os.ReadDir(c.cfg.DevRoot)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil, nil
		}
		return nil, err
	}

	requireChar := c.requireCharDevice()
	out := make(map[api.AcceleratorVendor][]string)
	for _, e := range entries {
		name := e.Name()
		if requireChar {
			info, statErr := e.Info()
			if statErr != nil || info.Mode()&os.ModeCharDevice == 0 {
				continue
			}
		}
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
	return out, nil
}

func buildDevFallbackDevices(devNodes map[api.AcceleratorVendor][]string) []api.AcceleratorDevice {
	if len(devNodes) == 0 {
		return nil
	}
	var out []api.AcceleratorDevice
	for vendor, nodes := range devNodes {
		cardCount := countIndexedCards(nodes, vendor)
		if cardCount == 0 && vendor == api.VendorHygon {
			// /dev/mkfd is a Hygon-specific KFD control device; when PCI sysfs is absent, record count=1.
			for _, n := range nodes {
				if filepath.Base(n) == "mkfd" {
					cardCount = 1
					break
				}
			}
		}
		if cardCount == 0 {
			continue
		}
		out = append(out, api.AcceleratorDevice{
			Vendor:      vendor,
			Count:       cardCount,
			DeviceNodes: append([]string(nil), nodes...),
		})
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Vendor < out[j].Vendor })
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

func readTrimmedLower(path string) (string, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return "", err
	}
	return strings.ToLower(strings.TrimSpace(string(raw))), nil
}
