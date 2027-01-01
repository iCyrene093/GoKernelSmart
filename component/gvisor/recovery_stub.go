//go:build !with_gvisor

// Package gvisor adjusts the gVisor stacks that our dependencies create.
package gvisor

// DisableRACK does nothing without gVisor.
func DisableRACK(any) {}
