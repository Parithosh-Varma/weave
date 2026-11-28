//go:build windows

package hw

import (
	"syscall"
	"unsafe"
)

var (
	user32           = syscall.NewLazyDLL("user32.dll")
	procLastInput    = user32.NewProc("GetLastInputInfo")
	kernel32         = syscall.NewLazyDLL("kernel32.dll")
	procGetTickCount = kernel32.NewProc("GetTickCount")
)

type lastInputInfo struct {
	cbSize uint32
	dwTime uint32
}

func windowsIdleSeconds() float64 {
	li := lastInputInfo{cbSize: uint32(unsafe.Sizeof(lastInputInfo{}))}
	r, _, _ := procLastInput.Call(uintptr(unsafe.Pointer(&li)))
	if r == 0 {
		return -1
	}
	now, _, _ := procGetTickCount.Call()
	return float64(uint32(now)-li.dwTime) / 1000
}
