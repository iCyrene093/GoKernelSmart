package executor

import (
	"fmt"
	"net"
	"net/netip"
	"os"
	"runtime"
	"strconv"
	"sync"
	"time"
	_ "unsafe"

	"github.com/metacubex/mihomo/adapter"
	"github.com/metacubex/mihomo/adapter/inbound"
	"github.com/metacubex/mihomo/adapter/outboundgroup"
	"github.com/metacubex/mihomo/component/auth"
	"github.com/metacubex/mihomo/component/ca"
	"github.com/metacubex/mihomo/component/dialer"
	"github.com/metacubex/mihomo/component/geodata"
	mihomoHttp "github.com/metacubex/mihomo/component/http"
	"github.com/metacubex/mihomo/component/iface"
	"github.com/metacubex/mihomo/component/keepalive"
	"github.com/metacubex/mihomo/component/profile"
	"github.com/metacubex/mihomo/component/profile/cachefile"
	"github.com/metacubex/mihomo/component/resolver"
	"github.com/metacubex/mihomo/component/resource"
	"github.com/metacubex/mihomo/component/smart/lightgbm"
	"github.com/metacubex/mihomo/component/sniffer"
	"github.com/metacubex/mihomo/component/trie"
	"github.com/metacubex/mihomo/component/updater"
	"github.com/metacubex/mihomo/config"
	C "github.com/metacubex/mihomo/constant"
	P "github.com/metacubex/mihomo/constant/provider"
	"github.com/metacubex/mihomo/dns"
	"github.com/metacubex/mihomo/listener"
	authStore "github.com/metacubex/mihomo/listener/auth"
	LC "github.com/metacubex/mihomo/listener/config"
	"github.com/metacubex/mihomo/listener/inner"
	"github.com/metacubex/mihomo/listener/tproxy"
	"github.com/metacubex/mihomo/log"
	"github.com/metacubex/mihomo/ntp/ntp"
	"github.com/metacubex/mihomo/tunnel"

	"golang.org/x/exp/maps"
)

var (
	mux sync.Mutex

	// closed when the providers of the last applied config are loaded
	providersLoaded chan struct{}
)

// loadProvidersTimeout is how long connections have to wait while providers are
// loaded. One that isn't cached is downloaded, and with a few dead links that
// takes minutes. A failed download doesn't keep the tunnel from running either.
const loadProvidersTimeout = 30 * time.Second

func readConfig(path string) ([]byte, error) {
	if _, err := os.Stat(path); os.IsNotExist(err) {
		return nil, err
	}
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}

	if len(data) == 0 {
		return nil, fmt.Errorf("configuration file %s is empty", path)
	}

	return data, err
}

// Parse config with default config path
func Parse() (*config.Config, error) {
	return ParseWithPath(C.Path.Config())
}

// ParseWithPath parse config with custom config path
func ParseWithPath(path string) (*config.Config, error) {
	buf, err := readConfig(path)
	if err != nil {
		return nil, err
	}

	return ParseWithBytes(buf)
}

// ParseWithBytes config with buffer
func ParseWithBytes(buf []byte) (*config.Config, error) {
	return config.Parse(buf)
}

// ApplyConfig dispatch configure to all parts without ExternalController
func ApplyConfig(cfg *config.Config, force bool) {
	mux.Lock()
	defer mux.Unlock()

	reload := providersLoaded != nil
	if reload {
		<-providersLoaded // connections are still handled while waiting here
	}

	log.SetLevel(cfg.General.LogLevel)

	proxyProviders, otherProxyProviders := splitLoaded(cfg.Providers, tunnel.Providers())
	ruleProviders, otherRuleProviders := splitLoaded(cfg.RuleProviders, tunnel.RuleProviders())

	closeSmart() // may take a while to save its data, the old groups still work meanwhile

	tunnel.OnSuspend()

	ca.ReplaceCertificates(cfg.TLS.CustomTrustCert, func(c string, err error) {
		log.Warnln("%s\nadd error: %s", c, err.Error())
	})

	updateExperimental(cfg.Experimental)
	updateUsers(cfg.Users)
	updateProxies(cfg.Proxies, cfg.Providers)
	updateRules(cfg.Rules, cfg.SubRules, cfg.RuleProviders)
	updateSniffer(cfg.Sniffer)
	updateHosts(cfg.Hosts)
	updateGeneral(cfg.General, true)
	bootstrap := updateDNS(cfg.DNS, cfg.General.IPv6)
	updateNTP(cfg.NTP, bootstrap) // initialize NTP after DNS because an NTP server may be a hostname.
	updateListeners(cfg.General, cfg.Listeners, force)
	updateTun(cfg.General) // tun should not care "force"
	updateIPTables(cfg, reload)
	updateTunnels(cfg.Tunnels)

	tunnel.OnInnerLoading()

	initInnerTcp()
	updateProfile(cfg) // the selected proxies must not depend on the providers being loaded in time
	providersLoaded = runLimited(func(ready func()) {
		loadProvider(proxyProviders)
		updateProfile(cfg)
		loadProvider(ruleProviders)
		ready()
		loadProvider(otherProxyProviders)
		loadProvider(otherRuleProviders)
		runtime.GC()
	}, loadProvidersTimeout)
	tunnel.OnRunning()
	updateUpdater(cfg)

	resolver.ResetConnection()
}

// splitLoaded separates the providers that the running config already has to do without.
// Their server likely still can't be reached, and while a config is applied no new
// connection gets through. So these are loaded after the others, when the tunnel is
// running again.
func splitLoaded[T P.Provider](providers, running map[string]T) (loaded, missing map[string]T) {
	loaded, missing = make(map[string]T), make(map[string]T)
	for name, pv := range providers {
		old, ok := running[name]
		if ok && old.VehicleType() == P.HTTP && neverUpdated(old) {
			missing[name] = pv
		} else {
			loaded[name] = pv
		}
	}
	return
}

func neverUpdated(pv any) bool {
	fetcher, ok := pv.(interface{ UpdatedAt() time.Time })
	return ok && fetcher.UpdatedAt().IsZero()
}

// runLimited runs f and waits until it calls ready, at most once, or returns, but not longer than
// timeout. The returned channel is closed when f is done.
func runLimited(f func(ready func()), timeout time.Duration) chan struct{} {
	ready, done := make(chan struct{}), make(chan struct{})
	go func() {
		defer close(done)
		f(func() { close(ready) })
	}()
	timer := time.NewTimer(timeout)
	defer timer.Stop()
	select {
	case <-ready:
	case <-done:
	case <-timer.C:
		log.Warnln("Providers aren't loaded after %s, start without the missing ones", timeout)
	}
	return done
}

func initInnerTcp() {
	inner.New(tunnel.Tunnel)
}

func GetGeneral() *config.General {
	ports := listener.GetPorts()
	var authenticator []string
	if auth := authStore.Default.Authenticator(); auth != nil {
		authenticator = auth.Users()
	}

	general := &config.General{
		Inbound: config.Inbound{
			Port:              ports.Port,
			SocksPort:         ports.SocksPort,
			RedirPort:         ports.RedirPort,
			TProxyPort:        ports.TProxyPort,
			MixedPort:         ports.MixedPort,
			Tun:               listener.GetTunConf(),
			TuicServer:        listener.GetTuicConf(),
			ShadowSocksConfig: ports.ShadowSocksConfig,
			VmessConfig:       ports.VmessConfig,
			Authentication:    authenticator,
			SkipAuthPrefixes:  inbound.SkipAuthPrefixes(),
			LanAllowedIPs:     inbound.AllowedIPs(),
			LanDisAllowedIPs:  inbound.DisAllowedIPs(),
			AllowLan:          listener.AllowLan(),
			BindAddress:       listener.BindAddress(),
			InboundTfo:        inbound.Tfo(),
			InboundMPTCP:      inbound.MPTCP(),
		},
		Mode:         tunnel.Mode(),
		UnifiedDelay: adapter.UnifiedDelay.Load(),
		LogLevel:     log.Level(),
		IPv6:         !resolver.DisableIPv6,
		Interface:    dialer.DefaultInterface.Load(),
		RoutingMark:  int(dialer.DefaultRoutingMark.Load()),
		GeoXUrl: config.GeoXUrl{
			GeoIp:   geodata.GeoIpUrl(),
			Mmdb:    geodata.MmdbUrl(),
			ASN:     geodata.ASNUrl(),
			GeoSite: geodata.GeoSiteUrl(),
		},
		GeoAutoUpdate:      updater.GeoAutoUpdate(),
		GeoUpdateInterval:  updater.GeoUpdateInterval(),
		GeodataMode:        geodata.GeodataMode(),
		GeodataLoader:      geodata.LoaderName(),
		GeositeMatcher:     geodata.SiteMatcherName(),
		TCPConcurrent:      dialer.GetTcpConcurrent(),
		FindProcessMode:    tunnel.FindProcessMode(),
		Sniffing:           tunnel.IsSniffing(),
		GlobalUA:           mihomoHttp.UA(),
		ETagSupport:        resource.ETag(),
		KeepAliveInterval:  int(keepalive.KeepAliveInterval() / time.Second),
		KeepAliveIdle:      int(keepalive.KeepAliveIdle() / time.Second),
		DisableKeepAlive:   keepalive.DisableKeepAlive(),
		LgbmAutoUpdate:     updater.LgbmAutoUpdate(),
		LgbmUpdateInterval: updater.LgbmUpdateInterval(),
		LgbmUrl:            lightgbm.LgbmUrl(),
	}

	return general
}

func updateListeners(general *config.General, listeners map[string]C.InboundListener, force bool) {
	if force {
		listener.PortRetry.Stop()
		listener.SetAllowLan(general.AllowLan)
		inbound.SetSkipAuthPrefixes(general.SkipAuthPrefixes)
		inbound.SetAllowedIPs(general.LanAllowedIPs)
		inbound.SetDisAllowedIPs(general.LanDisAllowedIPs)
		listener.SetBindAddress(general.BindAddress)
		listener.CloseMovedPorts(listener.Ports{
			Port:       general.Port,
			SocksPort:  general.SocksPort,
			RedirPort:  general.RedirPort,
			TProxyPort: general.TProxyPort,
			MixedPort:  general.MixedPort,
		})
	}

	listener.InboundRetry.Run(func() {
		listener.PatchInboundListeners(listeners, tunnel.Tunnel, true)
	})
	if !force {
		return
	}
	listener.PortRetry.Run(func() { reCreatePortListeners(general) })
}

func reCreatePortListeners(general *config.General) {
	listener.ReCreateHTTP(general.Port, tunnel.Tunnel)
	listener.ReCreateSocks(general.SocksPort, tunnel.Tunnel)
	listener.ReCreateRedir(general.RedirPort, tunnel.Tunnel)
	listener.ReCreateTProxy(general.TProxyPort, tunnel.Tunnel)
	listener.ReCreateMixed(general.MixedPort, tunnel.Tunnel)
	listener.ReCreateShadowSocks(general.ShadowSocksConfig, tunnel.Tunnel)
	listener.ReCreateVmess(general.VmessConfig, tunnel.Tunnel)
	listener.ReCreateTuic(general.TuicServer, tunnel.Tunnel)
}

func updateTun(general *config.General) {
	listener.ReCreateTun(general.Tun, tunnel.Tunnel)
}

func updateExperimental(c *config.Experimental) {
	if c.QUICGoDisableGSO {
		_ = os.Setenv("QUIC_GO_DISABLE_GSO", strconv.FormatBool(true))
	}
	if c.QUICGoDisableECN {
		_ = os.Setenv("QUIC_GO_DISABLE_ECN", strconv.FormatBool(true))
	}
	resolver.SetIP4PEnable(c.IP4PEnable)
}

func updateNTP(c *config.NTP, bootstrap resolver.Resolver) {
	if c.Enable {
		ntp.ReCreateNTPService(
			net.JoinHostPort(c.Server, strconv.Itoa(c.Port)),
			time.Duration(c.Interval),
			c.DialerProxy,
			tunnel.Tunnel,
			c.WriteToSystem,
			bootstrap,
		)
	} else {
		ntp.ReCreateNTPService("", 0, "", nil, false, nil)
	}
}

// updateDNS returns the resolver that the nameservers themselves are found with, nil without any.
func updateDNS(c *config.DNS, generalIPv6 bool) (bootstrap resolver.Resolver) {
	if !c.Enable {
		resolver.DefaultResolver = nil
		resolver.DefaultHostMapper = nil
		resolver.DefaultService = nil
		resolver.ProxyServerHostResolver = nil
		resolver.DirectHostResolver = nil
		dns.ReCreateServer("", nil, nil)
		return nil
	}

	ipv6 := c.IPv6 && generalIPv6
	r := dns.NewResolver(dns.Config{
		Main:                 c.NameServer,
		Fallback:             c.Fallback,
		IPv6:                 ipv6,
		IPv6Timeout:          c.IPv6Timeout,
		FallbackIPFilter:     c.FallbackIPFilter,
		FallbackDomainFilter: c.FallbackDomainFilter,
		FallbackLazyQuery:    c.FallbackLazyQuery,
		Default:              c.DefaultNameserver,
		Policy:               c.NameServerPolicy,
		ProxyServer:          c.ProxyServerNameserver,
		ProxyServerPolicy:    c.ProxyServerPolicy,
		DirectServer:         c.DirectNameServer,
		DirectFollowPolicy:   c.DirectFollowPolicy,
		CacheAlgorithm:       c.CacheAlgorithm,
		CacheMaxSize:         c.CacheMaxSize,
	})
	m := dns.NewEnhancer(dns.EnhancerConfig{
		IPv6:                 ipv6,
		EnhancedMode:         c.EnhancedMode,
		FakeIPPool:           c.FakeIPPool,
		FakeIPPool6:          c.FakeIPPool6,
		FakeIPSkipper:        c.FakeIPSkipper,
		FakeIPTTL:            c.FakeIPTTL,
		UseHosts:             c.UseHosts,
		FakeIPDisableMapping: c.FakeIPDisableMapping,
	})

	// reuse cache of old host mapper
	if old := resolver.DefaultHostMapper; old != nil {
		m.PatchFrom(old.(*dns.ResolverEnhancer))
	}

	s := dns.NewService(r, m)

	resolver.DefaultResolver = r
	resolver.DefaultHostMapper = m
	resolver.DefaultService = s
	resolver.UseSystemHosts = c.UseSystemHosts

	if r.ProxyResolver.Invalid() {
		resolver.ProxyServerHostResolver = r.ProxyResolver
	} else {
		resolver.ProxyServerHostResolver = r.Resolver
	}

	if r.DirectResolver.Invalid() {
		resolver.DirectHostResolver = r.DirectResolver
	} else {
		resolver.DirectHostResolver = r.Resolver
	}

	lc := inbound.NewListenConfig()
	lc.SetRouteMark(c.ListenRoutingMark)
	dns.ReCreateServer(c.Listen, lc, s)
	return r.Bootstrap()
}

func updateHosts(tree *trie.DomainTrie[resolver.HostValue]) {
	resolver.DefaultHosts = resolver.NewHosts(tree)
}

func updateProxies(proxies map[string]C.Proxy, providers map[string]P.ProxyProvider) {
	adapter.NewTestResults(maps.Values(tunnel.Proxies())).Apply(maps.Values(proxies))
	running := tunnel.Providers()
	for name, provider := range providers {
		old, ok := running[name]
		if provider, replaces := provider.(interface{ Replace([]C.Proxy) }); ok && replaces {
			provider.Replace(old.Proxies())
		}
	}
	tunnel.UpdateProxies(proxies, providers)
}

func updateRules(rules []C.Rule, subRules map[string][]C.Rule, ruleProviders map[string]P.RuleProvider) {
	tunnel.UpdateRules(rules, subRules, ruleProviders)
}

func loadProvider[T P.Provider](providers map[string]T) {
	load := func(pv T) {
		name := pv.Name()
		if pv.VehicleType() == P.Compatible {
			log.Infoln("Start initial compatible provider %s", name)
		} else {
			log.Infoln("Start initial provider %s", name)
		}

		if err := pv.Initial(); err != nil {
			switch pv.Type() {
			case P.Proxy:
				{
					log.Errorln("initial proxy provider %s error: %v", name, err)
				}
			case P.Rule:
				{
					log.Errorln("initial rule provider %s error: %v", name, err)
				}
			}
		}
	}

	wg := sync.WaitGroup{}
	ch := make(chan struct{}, concurrentCount)
	for _, pv := range providers {
		pv := pv
		wg.Add(1)
		ch <- struct{}{}
		go func() {
			defer func() { <-ch; wg.Done() }()
			load(pv)
		}()
	}
	wg.Wait()
}

func updateSniffer(snifferConfig *sniffer.Config) {
	dispatcher, err := sniffer.NewDispatcher(snifferConfig)
	if err != nil {
		log.Warnln("initial sniffer failed, err:%v", err)
	}

	tunnel.UpdateSniffer(dispatcher)

	if snifferConfig.Enable {
		log.Infoln("Sniffer is loaded and working")
	} else {
		log.Infoln("Sniffer is closed")
	}
}

func updateTunnels(tunnels []LC.Tunnel) {
	listener.TunnelRetry.Run(func() { listener.PatchTunnel(tunnels, tunnel.Tunnel) })
}

func updateUpdater(cfg *config.Config) {
	general := cfg.General
	updater.SetGeoAutoUpdate(general.GeoAutoUpdate)
	updater.SetGeoUpdateInterval(general.GeoUpdateInterval)

	updater.SetLgbmAutoUpdate(general.LgbmAutoUpdate)
	updater.SetLgbmUpdateInterval(general.LgbmUpdateInterval)

	controller := cfg.Controller
	updater.DefaultUiUpdater = updater.NewUiUpdater(controller.ExternalUI, controller.ExternalUIURL, controller.ExternalUIName)
	go updater.DefaultUiUpdater.AutoDownloadUI() // nothing else may wait for this download
}

//go:linkname temporaryUpdateGeneral github.com/metacubex/mihomo/config.temporaryUpdateGeneral
func temporaryUpdateGeneral(general *config.General) func() {
	oldGeneral := GetGeneral()
	updateGeneral(general, false)
	// TUN and iptables set a mark of their own, and still redirect every connection of
	// this process without it to the process itself. That must not happen while the
	// config is parsed, which takes long if geodata has to be downloaded.
	dialer.DefaultRoutingMark.CompareAndSwap(0, int32(oldGeneral.RoutingMark))
	return func() {
		updateGeneral(oldGeneral, false)
	}
}

func updateGeneral(general *config.General, logging bool) {
	tunnel.SetMode(general.Mode)
	tunnel.SetFindProcessMode(general.FindProcessMode)
	resolver.DisableIPv6 = !general.IPv6

	dialer.SetTcpConcurrent(general.TCPConcurrent)
	if logging && general.TCPConcurrent {
		log.Infoln("Use tcp concurrent")
	}

	inbound.SetTfo(general.InboundTfo)
	inbound.SetMPTCP(general.InboundMPTCP)

	keepalive.SetKeepAliveIdle(time.Duration(general.KeepAliveIdle) * time.Second)
	keepalive.SetKeepAliveInterval(time.Duration(general.KeepAliveInterval) * time.Second)
	keepalive.SetDisableKeepAlive(general.DisableKeepAlive)

	adapter.UnifiedDelay.Store(general.UnifiedDelay)

	dialer.DefaultInterface.Store(general.Interface)
	dialer.DefaultRoutingMark.Store(int32(general.RoutingMark))
	if logging && general.RoutingMark > 0 {
		log.Infoln("Use routing mark: %#x", general.RoutingMark)
	}

	iface.FlushCache()

	geodata.SetGeodataMode(general.GeodataMode)
	geodata.SetLoader(general.GeodataLoader)
	geodata.SetSiteMatcher(general.GeositeMatcher)
	geodata.SetGeoIpUrl(general.GeoXUrl.GeoIp)
	geodata.SetGeoSiteUrl(general.GeoXUrl.GeoSite)
	geodata.SetMmdbUrl(general.GeoXUrl.Mmdb)
	geodata.SetASNUrl(general.GeoXUrl.ASN)
	lightgbm.SetLgbmUrl(general.LgbmUrl)
	lightgbm.InitCollector(general.SmartCollectorSize)
	mihomoHttp.SetUA(general.GlobalUA)
	resource.SetETag(general.ETagSupport)
}

func updateUsers(users []auth.AuthUser) {
	authenticator := auth.NewAuthenticator(users)
	authStore.Default.SetAuthenticator(authenticator)
	if authenticator != nil {
		log.Infoln("Authentication of local server updated")
	}
}

func updateProfile(cfg *config.Config) {
	profileCfg := cfg.Profile

	profile.StoreSelected.Store(profileCfg.StoreSelected)
	if profileCfg.StoreSelected {
		patchSelectGroup(cfg.Proxies)
	}
}

func patchSelectGroup(proxies map[string]C.Proxy) {
	mapping := cachefile.Cache().SelectedMap()
	if mapping == nil {
		return
	}

	for name, outbound := range proxies {
		selector, ok := outbound.Adapter().(outboundgroup.SelectAble)
		if !ok {
			continue
		}

		selected, exist := mapping[name]
		if !exist {
			continue
		}

		selector.ForceSet(selected)
	}
}

// iptablesRoutingMark is the mark of our own connections if the config has none.
const iptablesRoutingMark = 2158

// keepIPTables reports whether the rules of the running config are also the ones for cfg.
func keepIPTables(cfg *config.Config) bool {
	iptables := cfg.IPTables
	if runtime.GOOS != "linux" || !iptables.Enable || cfg.General.Tun.Enable || cfg.General.TProxyPort == 0 {
		return false
	}
	var dnsPort uint16
	if iptables.DnsRedirect {
		listen, err := netip.ParseAddrPort(cfg.DNS.Listen)
		if err != nil || !cfg.DNS.Enable {
			return false
		}
		dnsPort = listen.Port()
	}
	inboundInterface := "lo"
	if iptables.InboundInterface != "" {
		inboundInterface = iptables.InboundInterface
	}
	mark := dialer.DefaultRoutingMark.Load()
	if mark == 0 {
		mark = iptablesRoutingMark
	}
	if !tproxy.TProxyIPTablesInPlace(inboundInterface, iptables.Bypass, uint16(cfg.General.TProxyPort), iptables.DnsRedirect, dnsPort, mark) {
		return false
	}
	dialer.DefaultRoutingMark.Store(mark)
	return true
}

// iptablesInterval is how often it is checked that the rules are still there.
const iptablesInterval = 20 * time.Second

var (
	iptablesAccess sync.Mutex    // to be locked after mux
	iptablesStop   chan struct{} // nil unless they are watched
)

func stopIPTablesWatch() {
	if iptablesStop != nil {
		close(iptablesStop)
		iptablesStop = nil
	}
}

func updateIPTables(cfg *config.Config, reload bool) {
	iptablesAccess.Lock()
	defer iptablesAccess.Unlock()
	stopIPTablesWatch()
	if !keepIPTables(cfg) {
		setIPTables(cfg, reload)
	}
	if runtime.GOOS == "linux" && cfg.IPTables.Enable && !cfg.General.Tun.Enable {
		iptablesStop = make(chan struct{})
		go watchIPTables(&config.Config{General: cfg.General, IPTables: cfg.IPTables, DNS: cfg.DNS}, iptablesStop)
	}
}

// watchIPTables puts the rules back when something removed them, like a firewall that starts
// again. Nothing was proxied until the next reload otherwise.
func watchIPTables(cfg *config.Config, stop <-chan struct{}) {
	// check returns false when the rules are missing.
	check := func(missing func()) bool {
		mux.Lock() // a new config changes the routing mark
		defer mux.Unlock()
		iptablesAccess.Lock()
		defer iptablesAccess.Unlock()
		select {
		case <-stop:
			return true
		default:
		}
		if keepIPTables(cfg) {
			return true
		}
		missing()
		return false
	}
	for {
		select {
		case <-stop:
			return
		case <-time.After(iptablesInterval):
		}
		if check(func() {}) {
			continue
		}
		// It can't tell while another program changes the rules.
		time.Sleep(2 * time.Second)
		check(func() {
			log.Warnln("[IPTABLES] The rules were removed by another program, setting them again")
			setIPTables(cfg, true)
		})
	}
}

func setIPTables(cfg *config.Config, reload bool) {
	tproxy.CleanupTProxyIPTables()

	iptables := cfg.IPTables
	if runtime.GOOS != "linux" || !iptables.Enable {
		return
	}

	var err error
	defer func() {
		if err != nil {
			log.Errorln("[IPTABLES] setting iptables failed: %s", err.Error())
			if reload {
				tproxy.CleanupTProxyIPTables() // don't end the running process with all its connections
				return
			}
			os.Exit(2)
		}
	}()

	if cfg.General.Tun.Enable {
		err = fmt.Errorf("when tun is enabled, iptables cannot be set automatically")
		return
	}

	var (
		inboundInterface = "lo"
		bypass           = iptables.Bypass
		tProxyPort       = cfg.General.TProxyPort
		dnsCfg           = cfg.DNS
		DnsRedirect      = iptables.DnsRedirect

		dnsPort netip.AddrPort
	)

	if tProxyPort == 0 {
		err = fmt.Errorf("tproxy-port must be greater than zero")
		return
	}

	if DnsRedirect {
		if !dnsCfg.Enable {
			err = fmt.Errorf("DNS server must be enable")
			return
		}

		dnsPort, err = netip.ParseAddrPort(dnsCfg.Listen)
		if err != nil {
			err = fmt.Errorf("DNS server must be correct")
			return
		}
	}

	if iptables.InboundInterface != "" {
		inboundInterface = iptables.InboundInterface
	}

	dialer.DefaultRoutingMark.CompareAndSwap(0, iptablesRoutingMark)

	err = tproxy.SetTProxyIPTables(inboundInterface, bypass, uint16(tProxyPort), DnsRedirect, dnsPort.Port())
	if err != nil {
		return
	}

	log.Infoln("[IPTABLES] Setting iptables completed")
}

func closeSmart() {
	for _, proxy := range tunnel.Proxies() {
		if proxy.Type() == C.Smart {
			adapter := proxy.Adapter()
			if smart, ok := adapter.(*outboundgroup.Smart); ok {
				smart.Close()
			}
		}
	}
}

func Shutdown() {
	listener.Cleanup()
	iptablesAccess.Lock()
	stopIPTablesWatch()
	tproxy.CleanupTProxyIPTables()
	iptablesAccess.Unlock()
	resolver.StoreFakePoolState()

	closeSmart()

	log.Warnln("Mihomo shutting down")
}
