//go:build !windows

package hw

import "github.com/parithosh-varma/weave/internal/state"

func windowsBattery() *state.Battery { return &state.Battery{Present: false, OnAC: true} }
