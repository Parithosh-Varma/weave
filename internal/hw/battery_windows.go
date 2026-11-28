//go:build windows

package hw

import (
	"syscall"
	"unsafe"

	"github.com/parithosh-varma/weave/internal/state"
)

var (
	kernel32Batt = syscall.NewLazyDLL("kernel32.dll")
	procSysPower = kernel32Batt.NewProc("GetSystemPowerStatus")
)

type systemPowerStatus struct {
	ACLineStatus        byte
	BatteryFlag         byte
	BatteryLifePct      byte
	SystemStatusFlag    byte
	BatteryLifeTime     uint32
	BatteryFullLifeTime uint32
}

func windowsBattery() *state.Battery {
	var s systemPowerStatus
	r, _, _ := procSysPower.Call(uintptr(unsafe.Pointer(&s)))
	if r == 0 {
		return &state.Battery{Present: false, OnAC: true}
	}
	b := &state.Battery{Present: true, Percent: float64(s.BatteryLifePct)}
	b.OnAC = s.ACLineStatus == 1
	b.Charging = b.OnAC && s.BatteryFlag == 8 // charging
	return b
}
