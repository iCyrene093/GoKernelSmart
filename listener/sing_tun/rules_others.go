//go:build !linux || android

package sing_tun

import tun "github.com/metacubex/sing-tun"

type ruleKeeper struct{}

func keepRules(tun.Options) *ruleKeeper { return nil }

func (k *ruleKeeper) Close() error { return nil }
