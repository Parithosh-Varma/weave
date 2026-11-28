// Package hw detects the static and dynamic properties of the machine the
// agent runs on. Static values are reported once at enrollment; load values
// are sampled for heartbeats and for the scheduler.
package hw

import (
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/shirou/gopsutil/v4/cpu"
	"github.com/shirou/gopsutil/v4/disk"
	"github.com/shirou/gopsutil/v4/mem"

	"github.com/parithosh-varma/weave/internal/state"
)

type Info struct {
	HW      state.Hardware
	DataDir string
}

// Detect collects the static hardware description.
func Detect(dataDir string) Info {
	h := state.Hardware{
		OS:       runtime.GOOS,
		Arch:     runtime.GOARCH,
		Cores:    runtime.NumCPU(),
		Hostname: hostname(),
	}
	if vm, err := mem.VirtualMemory(); err == nil {
		h.MemTotal = vm.Total
	}
	if du, err := disk.Usage(dataDir); err == nil {
		h.DiskTotal = du.Total
	}
	h.CPUModel = cpuModel()
	h.Accels = detectAccels()
	return Info{HW: h, DataDir: dataDir}
}

func hostname() string {
	h, err := os.Hostname()
	if err != nil {
		return "unknown"
	}
	return h
}

func cpuModel() string {
	switch runtime.GOOS {
	case "darwin":
		if out, err := exec.Command("sysctl", "-n", "machdep.cpu.brand_string").Output(); err == nil {
			return strings.TrimSpace(string(out))
		}
	case "linux":
		if b, err := os.ReadFile("/proc/cpuinfo"); err == nil {
			for _, line := range strings.Split(string(b), "\n") {
				if strings.HasPrefix(line, "model name") {
					parts := strings.SplitN(line, ":", 2)
					if len(parts) == 2 {
						return strings.TrimSpace(parts[1])
					}
				}
			}
		}
	case "windows":
		if out, err := exec.Command("wmic", "cpu", "get", "name").Output(); err == nil {
			lines := strings.Split(strings.TrimSpace(string(out)), "\n")
			if len(lines) > 1 {
				return strings.TrimSpace(lines[1])
			}
		}
	}
	return runtime.GOARCH
}

func detectAccels() []state.Accel {
	var out []state.Accel
	switch runtime.GOOS {
	case "darwin":
		// Every Mac that can run current macOS exposes Metal; unified memory
		// means there is no separate VRAM figure.
		out = append(out, state.Accel{Kind: state.AccelMetal, Name: "Apple Metal", Count: 1})
	case "linux", "windows":
		if name, vram, ok := nvidia(); ok {
			out = append(out, state.Accel{Kind: state.AccelCUDA, Name: name, VRAM: vram, Count: 1})
		}
		if runtime.GOOS == "linux" {
			if _, err := os.Stat("/dev/kfd"); err == nil {
				out = append(out, state.Accel{Kind: state.AccelROCm, Name: "AMD ROCm", Count: 1})
			}
		}
	}
	out = append(out, state.Accel{Kind: state.AccelCPU, Name: cpuModel(), Count: runtime.NumCPU()})
	return out
}

func nvidia() (string, uint64, bool) {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	out, err := exec.CommandContext(ctx, "nvidia-smi", "--query-gpu=name,memory.total", "--format=csv,noheader,nounits").Output()
	if err != nil {
		return "", 0, false
	}
	line := strings.Split(strings.TrimSpace(string(out)), "\n")[0]
	parts := strings.Split(line, ",")
	if len(parts) < 2 {
		return strings.TrimSpace(line), 0, true
	}
	mb, _ := strconv.ParseUint(strings.TrimSpace(parts[1]), 10, 64)
	return strings.TrimSpace(parts[0]), mb * 1024 * 1024, true
}

var (
	lastCPU  cpu.TimesStat
	lastCPUT time.Time
	cpuMu    sync.Mutex
)

// Sample returns the current load. It never blocks longer than a few ms.
func (i Info) Sample() state.Load {
	l := state.Load{IdleSeconds: IdleSeconds()}
	cpuMu.Lock()
	if t, err := cpu.Times(false); err == nil && len(t) > 0 {
		cur := t[0]
		if !lastCPUT.IsZero() {
			dt := cur.Total() - lastCPU.Total()
			di := cur.Idle - lastCPU.Idle
			if dt > 0 {
				l.CPUPercent = clamp((dt-di)/dt*100, 0, 100)
			}
		}
		lastCPU, lastCPUT = cur, time.Now()
	}
	cpuMu.Unlock()
	if vm, err := mem.VirtualMemory(); err == nil {
		l.MemUsed = vm.Used
		l.MemFree = vm.Available
	}
	if du, err := disk.Usage(i.DataDir); err == nil {
		l.DiskFree = du.Free
	}
	return l
}

func clamp(v, lo, hi float64) float64 {
	if v < lo {
		return lo
	}
	if v > hi {
		return hi
	}
	return v
}

// IdleSeconds reports seconds since the last local user input, or -1 when the
// platform cannot tell us (e.g. headless Linux without X).
func IdleSeconds() float64 {
	switch runtime.GOOS {
	case "darwin":
		out, err := exec.Command("ioreg", "-c", "IOHIDSystem", "-d", "4").Output()
		if err != nil {
			return -1
		}
		for _, line := range strings.Split(string(out), "\n") {
			if strings.Contains(line, "HIDIdleTime") {
				f := strings.Fields(line)
				if len(f) >= 3 {
					if ns, err := strconv.ParseUint(strings.TrimSpace(f[len(f)-1]), 10, 64); err == nil {
						return float64(ns) / 1e9
					}
				}
			}
		}
		return -1
	case "linux":
		if out, err := exec.Command("xprintidle").Output(); err == nil {
			if ms, err := strconv.ParseUint(strings.TrimSpace(string(out)), 10, 64); err == nil {
				return float64(ms) / 1000
			}
		}
		return -1
	case "windows":
		return windowsIdleSeconds()
	}
	return -1
}

// Workspace returns the sandboxed per-task working directory.
func (i Info) Workspace(id string) (string, error) {
	dir := filepath.Join(i.DataDir, "work", sanitize(id))
	return dir, os.MkdirAll(dir, 0o700)
}

func sanitize(s string) string {
	var b strings.Builder
	for _, r := range s {
		if (r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') || (r >= '0' && r <= '9') || r == '-' || r == '_' {
			b.WriteRune(r)
		} else {
			b.WriteByte('_')
		}
	}
	return b.String()
}
