//go:build !windows

package hw

func windowsIdleSeconds() float64 { return -1 }
