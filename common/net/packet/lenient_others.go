//go:build !linux

package packet

func withoutInterface(oob []byte, err error) []byte { return nil }
