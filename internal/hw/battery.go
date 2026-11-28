package hw

import (
	"os"
	"runtime"
	"strconv"
	"strings"

	"github.com/parithosh-varma/weave/internal/state"
)

// Battery reports power state, or Present=false on machines without one.
func Battery() *state.Battery {
	switch runtime.GOOS {
	case "darwin":
		return darwinBattery()
	case "linux":
		return linuxBattery()
	case "windows":
		return windowsBattery()
	}
	return &state.Battery{Present: false, OnAC: true}
}

func darwinBattery() *state.Battery {
	out, err := execOutput("pmset", "-g", "batt")
	if err != nil || !strings.Contains(out, "InternalBattery") {
		return &state.Battery{Present: false, OnAC: true}
	}
	b := &state.Battery{Present: true}
	for _, line := range strings.Split(out, "\n") {
		line = strings.TrimSpace(line)
		if strings.Contains(line, "charging") || strings.Contains(line, "finishing charge") {
			b.Charging, b.OnAC = true, true
		}
		if strings.Contains(line, "charged") {
			b.OnAC = true
		}
		if strings.Contains(line, "AC attached") || strings.Contains(line, "on AC") {
			b.OnAC = true
		}
		if i := strings.Index(line, "%"); i > 0 {
			if v, err := strconv.ParseFloat(strings.TrimSpace(line[i-3:i]), 64); err == nil {
				b.Percent = v
			}
		}
	}
	return b
}

func linuxBattery() *state.Battery {
	b := &state.Battery{}
	// /sys/class/power_supply/BAT* or BAT0..N
	entries, err := os.ReadDir("/sys/class/power_supply")
	if err != nil {
		return &state.Battery{Present: false, OnAC: true}
	}
	found := false
	for _, e := range entries {
		name := e.Name()
		if !strings.HasPrefix(name, "BAT") {
			continue
		}
		found = true
		b.Present = true
		if v, err := readInt("/sys/class/power_supply/" + name + "/capacity"); err == nil {
			b.Percent = float64(v)
		}
		if st, err := os.ReadFile("/sys/class/power_supply/" + name + "/status"); err == nil {
			s := strings.TrimSpace(string(st))
			b.Charging = s == "Charging" || s == "Full"
			b.OnAC = s != "Discharging"
		}
		if b.Present && (b.Percent > 0 || b.Charging) {
			break
		}
	}
	// AC adapter may exist without BAT; on a desktop there is no BAT dir.
	if !found {
		return &state.Battery{Present: false, OnAC: true}
	}
	if b.OnAC == false && b.Charging == false && b.Percent == 0 {
		b.OnAC = true
	}
	return b
}

func readInt(p string) (int, error) {
	b, err := os.ReadFile(p)
	if err != nil {
		return 0, err
	}
	return strconv.Atoi(strings.TrimSpace(string(b)))
}
