//go:build !linux || android

package sing_tun

import tun "github.com/metacubex/sing-tun"

func watchLocalAddresses(tun.NetworkUpdateMonitor, string) {}
