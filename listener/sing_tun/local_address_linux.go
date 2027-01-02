//go:build linux && !android

package sing_tun

import (
	"net/netip"
	"sync"

	"github.com/metacubex/mihomo/component/iface"
	"github.com/metacubex/mihomo/log"

	"github.com/metacubex/nftables"
	tun "github.com/metacubex/sing-tun"
	"go4.org/netipx"
	"golang.org/x/exp/slices"
)

// watchLocalAddresses keeps the addresses of this host and its networks known to the
// rules of auto-redirect. The library means to do that, but compares the new addresses with
// themselves. So connections to a new address of this host, and to a new LAN, were taken
// for those to proxy: also all to a router whose LAN came up after the start.
func watchLocalAddresses(network tun.NetworkUpdateMonitor, tableName string) {
	var access sync.Mutex
	var last []netip.Prefix
	update := later(func() {
		access.Lock()
		defer access.Unlock()
		iface.FlushCache()
		addresses, err := localAddresses()
		if err != nil || slices.Equal(addresses, last) {
			return
		}
		if err = setLocalAddresses(tableName, addresses); err != nil {
			log.Errorln("[TUN] update local addresses of auto-redirect: %s", err)
			return
		}
		last = addresses
	}, checkDelay)
	network.RegisterCallback(update)
	update() // for changes since the start
}

// localAddresses are the same as the library uses.
func localAddresses() (addresses []netip.Prefix, err error) {
	interfaces, err := iface.Interfaces()
	if err != nil {
		return nil, err
	}
	for _, netInterface := range interfaces {
		for _, prefix := range netInterface.Addresses {
			if netInterface.Name == "lo" || prefix.Addr().IsGlobalUnicast() {
				addresses = append(addresses, prefix.Masked())
			}
		}
	}
	slices.SortFunc(addresses, func(a, b netip.Prefix) int {
		if c := a.Addr().Compare(b.Addr()); c != 0 {
			return c
		}
		return a.Bits() - b.Bits()
	})
	return slices.Compact(addresses), nil
}

func setLocalAddresses(tableName string, addresses []netip.Prefix) error {
	nft, err := nftables.New()
	if err != nil {
		return err
	}
	defer nft.CloseLasting()
	table, err := nft.ListTableOfFamily(tableName, nftables.TableFamilyINet)
	if err != nil {
		return nil // without nftables, or closed meanwhile
	}
	sets, err := nft.GetSets(table)
	if err != nil {
		return err
	}
	for _, set := range sets {
		is4 := set.Name == "inet4_local_address_set"
		if !is4 && set.Name != "inet6_local_address_set" {
			continue
		}
		elements, err := setElements(addresses, is4)
		if err != nil {
			return err
		}
		nft.FlushSet(set)
		if len(elements) == 0 {
			continue
		}
		if err = nft.SetAddElements(set, elements); err != nil {
			return err
		}
	}
	return nft.Flush() // all at once or not at all
}

func setElements(addresses []netip.Prefix, is4 bool) (elements []nftables.SetElement, err error) {
	var builder netipx.IPSetBuilder
	for _, prefix := range addresses {
		if prefix.Addr().Is4() == is4 {
			builder.AddPrefix(prefix)
		}
	}
	set, err := builder.IPSet()
	if err != nil {
		return nil, err
	}
	for _, r := range set.Ranges() {
		elements = append(elements, nftables.SetElement{Key: r.From().AsSlice()})
		if end := r.To().Next(); end.IsValid() {
			elements = append(elements, nftables.SetElement{Key: end.AsSlice(), IntervalEnd: true})
		}
	}
	return elements, nil
}
