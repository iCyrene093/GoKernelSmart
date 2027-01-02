//go:build !linux || android

package sing_tun

import tun "github.com/metacubex/sing-tun"

type deviceWatch struct{}

func watchDevice(tun.Options, string, func(string)) *deviceWatch { return nil }

func (w *deviceWatch) Close() error { return nil }
