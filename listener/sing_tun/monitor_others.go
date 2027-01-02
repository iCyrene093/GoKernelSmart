//go:build !linux || android

package sing_tun

import (
	tun "github.com/metacubex/sing-tun"
	"github.com/metacubex/sing/common/logger"
)

func newDefaultInterfaceMonitor(network tun.NetworkUpdateMonitor, logger logger.Logger, options tun.DefaultInterfaceMonitorOptions) (tun.DefaultInterfaceMonitor, error) {
	return tun.NewDefaultInterfaceMonitor(spacedMonitor{network}, logger, options)
}
