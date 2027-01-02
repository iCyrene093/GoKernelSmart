package dns

import (
	"context"
	"errors"
	"net/netip"
	"sync"
	"time"

	"github.com/metacubex/mihomo/common/arc"
	"github.com/metacubex/mihomo/common/lru"
	"github.com/metacubex/mihomo/common/singleflight"
	"github.com/metacubex/mihomo/component/iface"
	"github.com/metacubex/mihomo/component/resolver"
	"github.com/metacubex/mihomo/component/trie"
	C "github.com/metacubex/mihomo/constant"
	"github.com/metacubex/mihomo/log"

	D "github.com/miekg/dns"
	"github.com/samber/lo"
	"golang.org/x/exp/maps"
)

type dnsClient interface {
	ExchangeContext(ctx context.Context, m *D.Msg) (msg *D.Msg, err error)
	Address() string
	ResetConnection()
}

type dnsCache interface {
	GetWithExpire(key string) (*D.Msg, time.Time, bool)
	SetWithExpire(key string, value *D.Msg, expire time.Time)
	Delete(key string)
	Clear()
}

type result struct {
	Msg   *D.Msg
	Error error
}

type Resolver struct {
	ipv6                  bool
	ipv6Timeout           time.Duration
	main                  []dnsClient
	fallback              []dnsClient
	fallbackDomainFilters []C.DomainMatcher
	fallbackIPFilters     []C.IpMatcher
	fallbackLazyQuery     bool
	group                 singleflight.Group[*D.Msg]
	cache                 dnsCache
	policy                []dnsPolicy
	policyClients         []dnsClient // clients that only exist because of policy
	defaultResolver       *Resolver

	// Serialize network changes with the final cache write, never with I/O.
	networkMu  sync.RWMutex
	network    time.Time
	generation uint64
	resets     int
	late       map[string][]*lateLookup // oldest first, those that wait for the main servers
}

func (r *Resolver) LookupIPPrimaryIPv4(ctx context.Context, host string) (ips []netip.Addr, err error) {
	ch := make(chan []netip.Addr, 1)
	go func() {
		defer close(ch)
		ip, err := r.lookupIP(ctx, host, D.TypeAAAA)
		if err != nil {
			return
		}
		ch <- ip
	}()

	ips, err = r.lookupIP(ctx, host, D.TypeA)
	if err == nil {
		return
	}

	ip, open := <-ch
	if !open {
		return nil, resolver.ErrIPNotFound
	}

	return ip, nil
}

func (r *Resolver) LookupIP(ctx context.Context, host string) (ips []netip.Addr, err error) {
	ch := make(chan []netip.Addr, 1)
	go func() {
		defer close(ch)
		ip, err := r.lookupIP(ctx, host, D.TypeAAAA)
		if err != nil {
			return
		}

		ch <- ip
	}()

	ips, err = r.lookupIP(ctx, host, D.TypeA)
	if err != nil {
		// There is nothing to return without the ipv6 result, so wait for it.
		ipv6s, open := <-ch
		if !open {
			return nil, resolver.ErrIPNotFound
		}
		return ipv6s, nil
	}
	var waitIPv6 *time.Timer
	if r != nil && r.ipv6Timeout > 0 {
		waitIPv6 = time.NewTimer(r.ipv6Timeout)
	} else {
		waitIPv6 = time.NewTimer(100 * time.Millisecond)
	}
	defer waitIPv6.Stop()
	select {
	case ipv6s := <-ch:
		ips = append(ips, ipv6s...)
	case <-waitIPv6.C:
		// wait ipv6 result
	}

	return ips, nil
}

// LookupIPv4 request with TypeA
func (r *Resolver) LookupIPv4(ctx context.Context, host string) ([]netip.Addr, error) {
	return r.lookupIP(ctx, host, D.TypeA)
}

// LookupIPv6 request with TypeAAAA
func (r *Resolver) LookupIPv6(ctx context.Context, host string) ([]netip.Addr, error) {
	return r.lookupIP(ctx, host, D.TypeAAAA)
}

func (r *Resolver) shouldIPFallback(ip netip.Addr) bool {
	for _, filter := range r.fallbackIPFilters {
		if filter.MatchIp(ip) {
			return true
		}
	}
	return false
}

func (r *Resolver) ResolveECH(ctx context.Context, host string) ([]byte, error) {
	query := &D.Msg{}
	query.SetQuestion(D.Fqdn(host), D.TypeHTTPS)

	msg, err := r.ExchangeContext(ctx, query)
	if err != nil {
		return nil, err
	}

	for _, rr := range msg.Answer {
		switch resource := rr.(type) {
		case *D.HTTPS:
			for _, value := range resource.Value {
				if echConfig, ok := value.(*D.SVCBECHConfig); ok {
					return echConfig.ECH, nil
				}
			}
		}
	}
	return nil, errors.New("no ECH config found in DNS records")
}

// ExchangeContext a batch of dns request with context.Context, and it use cache
func (r *Resolver) ExchangeContext(ctx context.Context, m *D.Msg) (msg *D.Msg, err error) {
	if len(m.Question) == 0 {
		return nil, errors.New("should have one question at least")
	}
	continueFetch := false
	defer func() {
		if continueFetch || errors.Is(err, context.DeadlineExceeded) || errors.Is(err, context.Canceled) {
			go func() {
				ctx, cancel := context.WithTimeout(context.Background(), resolver.DefaultDNSTimeout)
				defer cancel()
				_, _ = r.exchangeWithoutCache(ctx, m) // ignore result, just for putMsgToCache
			}()
		}
	}()

	q := m.Question[0]
	domain := msgToDomain(m)
	r.checkNetwork()
	msg, expireTime, hit := getMsgFromCache(r.cache, q)
	if hit {
		log.Debugln("[DNS] cache hit %s --> %s, expire at %s", domain, msgToLogString(msg), expireTime.Format("2006-01-02 15:04:05"))
		now := time.Now()
		if expireTime.Before(now) {
			outdated := isKeptAnyway(msg, q.Qtype)
			setMsgTTL(msg, uint32(1))
			if isIPRequest(q) && (outdated || !hasRecord(msg, q.Qtype)) {
				// Unlike an address that just expired this is of little use, there may be a
				// better one by now.
				fetchCtx, cancel := context.WithTimeout(ctx, expiredPatience)
				defer cancel()
				if fresh, fetchErr := r.exchangeWithoutCache(fetchCtx, m); fetchErr == nil {
					return fresh, nil
				}
				return // the fetch goes on if it just takes longer
			}
			continueFetch = true // Continue fetch
		} else if !isKeptAnyway(msg, q.Qtype) {
			// updating TTL by subtracting common delta time from each DNS record
			updateMsgTTL(msg, uint32(time.Until(expireTime).Seconds()))
		}
		return
	}
	return r.exchangeWithoutCache(ctx, m)
}

// ExchangeWithoutCache a batch of dns request, and it do NOT GET from cache
func (r *Resolver) exchangeWithoutCache(ctx context.Context, m *D.Msg) (msg *D.Msg, err error) {
	q := m.Question[0]

	retryNum := 0
	retryMax := 3
	fn := func() (result *D.Msg, err error) {
		r.networkMu.RLock()
		generation := r.generation
		r.networkMu.RUnlock()
		ctx, cancel := context.WithTimeout(context.Background(), resolver.DefaultDNSTimeout) // reset timeout in singleflight
		cache := false
		var late func() *D.Msg

		defer func() {
			if err != nil {
				cancel()
				result = &D.Msg{}
				result.Opcode = retryNum
				retryNum++
				return
			}
			if late != nil {
				r.storeUnconfirmed(q, result.Copy(), generation, late, cancel)
				return
			}
			cancel()
			if cache {
				r.networkMu.Lock()
				defer r.networkMu.Unlock()
				if generation == r.generation && r.resets == 0 {
					r.supersede(q.String(), nil)
					replaceMsgInCache(r.cache, q, result, false)
				}
			}
		}()

		isIPReq := isIPRequest(q)
		if isIPReq {
			cache = true
			result, late, err = r.ipExchange(ctx, m)
			return
		}

		if matched := r.matchPolicy(m); len(matched) != 0 {
			result, cache, err = batchExchange(ctx, matched, m)
			return
		}
		result, cache, err = batchExchange(ctx, r.main, m)
		return
	}

	ch := r.group.DoChan(q.String(), fn)

	var result singleflight.Result[*D.Msg]

	select {
	case result = <-ch:
		break
	case <-ctx.Done():
		select {
		case result = <-ch: // maybe ctxDone and chFinish in same time, get DoChan's result as much as possible
			break
		default:
			go func() { // start a retrying monitor in background
				result := <-ch
				ret, err, shared := result.Val, result.Err, result.Shared
				if err != nil && !shared && ret.Opcode < retryMax { // retry
					r.group.DoChan(q.String(), fn)
				}
			}()
			return nil, ctx.Err()
		}
	}

	ret, err, shared := result.Val, result.Err, result.Shared
	if err != nil && !shared && ret.Opcode < retryMax { // retry
		r.group.DoChan(q.String(), fn)
	}

	if err == nil {
		msg = ret
		if shared {
			msg = msg.Copy()
		}
	}

	return
}

// lateLookup is one that gave an answer for now and waits for the main servers.
type lateLookup struct {
	superseded bool // a later lookup of the name got its answer
}

// supersede is called with networkMu held for each answer that isn't just for now. The lookups
// that started before by must not store theirs anymore, all of them if by is nil. The cache
// itself doesn't tell: the newer answer may be gone from there already.
func (r *Resolver) supersede(key string, by *lateLookup) {
	lookups := r.late[key]
	for len(lookups) > 0 && lookups[0] != by {
		lookups[0].superseded = true
		lookups = lookups[1:]
	}
	r.setLate(key, lookups)
}

func (r *Resolver) setLate(key string, lookups []*lateLookup) {
	if len(lookups) == 0 {
		delete(r.late, key)
		return
	}
	if r.late == nil {
		r.late = make(map[string][]*lateLookup)
	}
	r.late[key] = lookups
}

// storeUnconfirmed caches an answer without a record that only the fallback servers gave, and
// what late returns once the main servers are done. Another lookup of the name can only start
// after it returned, but may be done before late.
func (r *Resolver) storeUnconfirmed(q D.Question, msg *D.Msg, generation uint64, late func() *D.Msg, done func()) {
	r.networkMu.Lock()
	defer r.networkMu.Unlock()
	if generation != r.generation || r.resets != 0 {
		done()
		return
	}
	key := q.String()
	// Even an expired address is better than none until the main servers are done.
	cached, _, _ := r.cache.GetWithExpire(key)
	keep := cached != nil && hasRecord(cached, q.Qtype)
	if !keep {
		putMsgToCache(r.cache, q, msg)
	}
	self := &lateLookup{}
	r.setLate(key, append(r.late[key], self))
	go func() {
		defer done()
		confirmed := late()
		r.networkMu.Lock()
		defer r.networkMu.Unlock()
		if self.superseded { // not in r.late anymore
			return
		}
		current := generation == r.generation && r.resets == 0
		if current && confirmed != nil {
			r.supersede(key, self)
			replaceMsgInCache(r.cache, q, confirmed, true)
		}
		r.setLate(key, lo.Without(r.late[key], self))
		if current && confirmed == nil && keep {
			if cached, expires, _ := r.cache.GetWithExpire(key); cached != nil && hasRecord(cached, q.Qtype) && expires.Before(time.Now()) {
				putMsgToCache(r.cache, q, msg)
			}
		}
	}()
}

func (r *Resolver) matchPolicy(m *D.Msg) []dnsClient {
	if r.policy == nil {
		return nil
	}

	domain := msgToDomain(m)
	if domain == "" {
		return nil
	}

	for _, policy := range r.policy {
		if dnsClients := policy.Match(domain); len(dnsClients) > 0 {
			return dnsClients
		}
	}
	return nil
}

func (r *Resolver) shouldOnlyQueryFallback(m *D.Msg) bool {
	if r.fallback == nil || len(r.fallbackDomainFilters) == 0 {
		return false
	}

	domain := msgToDomain(m)

	if domain == "" {
		return false
	}

	for _, df := range r.fallbackDomainFilters {
		if df.MatchDomain(domain) {
			return true
		}
	}

	return false
}

// mainPatience is how long the answer of the fallback servers is held back for the main
// ones. When those are down it would otherwise take the whole time an application waits,
// for every name. It leaves time to send a lost query again.
const mainPatience = 2 * time.Second

// noDataPatience is how much longer to wait when the fallback servers have no record. That is
// the usual answer for the IPv6 address of most names, so it can't take the whole time either.
const noDataPatience = time.Second

// noDataTTL is for an answer without a record that only the fallback servers gave: the main
// ones failed, didn't answer yet, or have one that is filtered. It must not hide an address
// for long.
const noDataTTL = 5

// expiredPatience is how long to wait for a new answer before an expired one without a record,
// or with an address that wasn't meant to be cached, is used again. It's short, as each lookup
// takes that long while the servers are down.
const expiredPatience = 500 * time.Millisecond

// ipExchange returns late with an answer without a record that the main servers didn't confirm.
// It waits for them if they didn't answer yet, as long as ctx is valid, and returns the answer
// to use from then on, or nil if they don't have one.
func (r *Resolver) ipExchange(ctx context.Context, m *D.Msg) (msg *D.Msg, late func() *D.Msg, err error) {
	if matched := r.matchPolicy(m); len(matched) != 0 {
		res := <-r.asyncExchange(ctx, matched, m)
		return res.Msg, nil, res.Error
	}

	onlyFallback := r.shouldOnlyQueryFallback(m)

	if onlyFallback {
		res := <-r.asyncExchange(ctx, r.fallback, m)
		return res.Msg, nil, res.Error
	}

	if r.fallback != nil {
		m = m.Copy() // the main servers may still use it when the caller doesn't wait anymore
	}
	msgCh := r.asyncExchange(ctx, r.main, m)

	if r.fallback == nil { // directly return if no fallback servers are available
		res := <-msgCh
		return res.Msg, nil, res.Error
	}

	var fallbackMsg <-chan *result
	if !r.fallbackLazyQuery {
		fallbackMsg = r.asyncExchange(ctx, r.fallback, m)
	}
	accept := func(res *result) bool {
		if res.Error != nil {
			return false
		}
		ips := msgToIP(res.Msg)
		return len(ips) != 0 && lo.EveryBy(ips, func(ip netip.Addr) bool {
			return !r.shouldIPFallback(ip)
		})
	}

	qType := m.Question[0].Qtype
	// the main servers know that there is no record, an error like FORMERR or NOTIMP doesn't tell
	confirms := func(mainRes *result) bool {
		return mainRes.Error == nil && !hasRecord(mainRes.Msg, qType) &&
			(mainRes.Msg.Rcode == D.RcodeSuccess || mainRes.Msg.Rcode == D.RcodeNameError)
	}
	// Neither has a record. It may only be cached as long as the main servers say, if they do:
	// they are the ones who will have it first.
	agree := func(mainRes *result, msg *D.Msg) *D.Msg {
		if records := lo.Concat(mainRes.Msg.Answer, mainRes.Msg.Ns); len(records) != 0 {
			limitMsgTTL(msg, cacheTTL(records, mainRes.Msg, qType))
		}
		return msg
	}
	// the main servers have answered, but not with something to use
	rejected := func(mainRes, res *result) (*D.Msg, func() *D.Msg, error) {
		if res.Error == nil && !hasRecord(res.Msg, qType) {
			if confirms(mainRes) {
				return agree(mainRes, res.Msg), nil, nil
			}
			limitMsgTTL(res.Msg, noDataTTL)
			return res.Msg, func() *D.Msg { return nil }, nil
		}
		return res.Msg, nil, res.Error
	}

	patience := time.NewTimer(mainPatience)
	defer patience.Stop()
	select {
	case res := <-msgCh:
		if accept(res) {
			return res.Msg, nil, res.Error // no need to wait for fallback result
		}
		if fallbackMsg == nil {
			fallbackMsg = r.asyncExchange(ctx, r.fallback, m)
		}
		return rejected(res, <-fallbackMsg)
	case <-patience.C:
	}

	if fallbackMsg == nil {
		fallbackMsg = r.asyncExchange(ctx, r.fallback, m)
	}
	noData := time.NewTimer(noDataPatience)
	defer noData.Stop()
	var res *result               // of the fallback servers
	var noDataCh <-chan time.Time // only once they answered that there is no record
	for {
		select {
		case mainRes := <-msgCh:
			if accept(mainRes) {
				return mainRes.Msg, nil, mainRes.Error
			}
			if res == nil {
				res = <-fallbackMsg
			}
			return rejected(mainRes, res)
		case res = <-fallbackMsg:
			// A fallback can return NOERROR with no matching record.
			// Keep that answer in case the main servers fail or stay silent.
			if res.Error == nil && res.Msg.Rcode == D.RcodeSuccess {
				if hasRecord(res.Msg, qType) {
					return res.Msg, nil, nil
				}
				noDataCh = noData.C
			}
			fallbackMsg = nil
		case <-noDataCh:
			confirmed := res.Msg.Copy()
			limitMsgTTL(res.Msg, noDataTTL)
			return res.Msg, func() *D.Msg {
				mainRes := <-msgCh
				if accept(mainRes) {
					return mainRes.Msg
				}
				if confirms(mainRes) {
					return agree(mainRes, confirmed)
				}
				return nil
			}, nil
		}
	}
}

func (r *Resolver) lookupIP(ctx context.Context, host string, dnsType uint16) (ips []netip.Addr, err error) {
	ip, err := netip.ParseAddr(host)
	if err == nil {
		ip = ip.Unmap()
		isIPv4 := ip.Is4()
		if dnsType == D.TypeAAAA && !isIPv4 {
			return []netip.Addr{ip}, nil
		} else if dnsType == D.TypeA && isIPv4 {
			return []netip.Addr{ip}, nil
		} else {
			return []netip.Addr{}, resolver.ErrIPVersion
		}
	}

	query := &D.Msg{}
	query.SetQuestion(D.Fqdn(host), dnsType)

	msg, err := r.ExchangeContext(ctx, query)
	if err != nil {
		return []netip.Addr{}, err
	}

	ips = msgToIP(msg)
	ipLength := len(ips)
	if ipLength == 0 {
		return []netip.Addr{}, resolver.ErrIPNotFound
	}

	return
}

func (r *Resolver) asyncExchange(ctx context.Context, client []dnsClient, msg *D.Msg) <-chan *result {
	ch := make(chan *result, 1)
	go func() {
		res, _, err := batchExchange(ctx, client, msg)
		ch <- &result{Msg: res, Error: err}
	}()
	return ch
}

// Invalid return this resolver can or can't be used
func (r *Resolver) Invalid() bool {
	if r == nil {
		return false
	}
	return len(r.main) > 0
}

// Transport resets run asynchronously and may block. Check before using the
// cache so even the first lookup on a new network (including bootstrap DNS)
// cannot reuse a split DNS answer or join an old query.
func (r *Resolver) checkNetwork() {
	r.networkMu.RLock()
	current := r.network.Equal(iface.LastNetworkChange())
	r.networkMu.RUnlock()
	if current {
		return
	}
	r.networkMu.Lock()
	defer r.networkMu.Unlock()
	if network := iface.LastNetworkChange(); !r.network.Equal(network) {
		r.network = network
		r.generation++
		r.group.Reset()
		r.cache.Clear()
	}
}

func (r *Resolver) ClearCache() {
	if r != nil && r.cache != nil {
		r.networkMu.Lock()
		defer r.networkMu.Unlock()
		r.generation++ // lookups from before must not fill it again
		r.cache.Clear()
	}
}

// Forgetting a lookup stops new callers from joining it, but its result
// could still overwrite a newer answer. Fence both ends of each reset,
// including when resets overlap.
func (r *Resolver) resetLookups(delta int) {
	r.networkMu.Lock()
	defer r.networkMu.Unlock()
	r.resets += delta
	r.generation++
	r.group.Reset()
}

func (r *Resolver) ResetConnection() {
	if r != nil {
		// The network changed: lookups still in flight went out on the old network and may never be
		// answered. Forget them before resetting the clients, which can block (DoH waits for clientMu),
		// so new requests start a fresh lookup right away instead of joining the old ones.
		r.resetLookups(1)
		defer r.resetLookups(-1)
		for _, c := range r.main {
			c.ResetConnection()
		}
		for _, c := range r.fallback {
			c.ResetConnection()
		}
		for _, c := range r.policyClients {
			c.ResetConnection()
		}
		if dr := r.defaultResolver; dr != nil {
			dr.ResetConnection()
		}
	}
}

type NameServer struct {
	Net          string
	Addr         string
	ProxyAdapter C.ProxyAdapter
	ProxyName    string
	Params       map[string]string
	PreferH3     bool
}

func (ns NameServer) Equal(ns2 NameServer) bool {
	defer func() {
		// C.ProxyAdapter compare maybe panic, just ignore
		recover()
	}()
	if ns.Net == ns2.Net &&
		ns.Addr == ns2.Addr &&
		ns.ProxyAdapter == ns2.ProxyAdapter &&
		ns.ProxyName == ns2.ProxyName &&
		maps.Equal(ns.Params, ns2.Params) &&
		ns.PreferH3 == ns2.PreferH3 {
		return true
	}
	return false
}

// transportEqual reports whether two NameServers share the same raw transport and
// may reuse a single client. It compares all fields except wrapper-only params.
func (ns NameServer) transportEqual(ns2 NameServer) bool {
	defer func() {
		// C.ProxyAdapter compare maybe panic, just ignore
		recover()
	}()
	paramsEqual := func(a, b map[string]string) bool {
		for k, v := range a {
			if isWrapperOnlyParam(k) {
				continue
			}
			if bv, ok := b[k]; !ok || bv != v {
				return false
			}
		}
		return true
	}
	return ns.Net == ns2.Net &&
		ns.Addr == ns2.Addr &&
		ns.ProxyAdapter == ns2.ProxyAdapter &&
		ns.ProxyName == ns2.ProxyName &&
		ns.PreferH3 == ns2.PreferH3 &&
		paramsEqual(ns.Params, ns2.Params) &&
		paramsEqual(ns2.Params, ns.Params)
}

type Policy struct {
	Domain      string
	Matcher     C.DomainMatcher
	NameServers []NameServer
}

type Config struct {
	Main, Fallback       []NameServer
	Default              []NameServer
	ProxyServer          []NameServer
	DirectServer         []NameServer
	DirectFollowPolicy   bool
	IPv6                 bool
	IPv6Timeout          uint
	FallbackIPFilter     []C.IpMatcher
	FallbackDomainFilter []C.DomainMatcher
	FallbackLazyQuery    bool
	Policy               []Policy
	ProxyServerPolicy    []Policy
	CacheAlgorithm       string
	CacheMaxSize         int
}

func (config Config) newCache() dnsCache {
	if config.CacheMaxSize == 0 {
		config.CacheMaxSize = 4096
	}
	switch config.CacheAlgorithm {
	case "arc":
		return arc.New(arc.WithSize[string, *D.Msg](config.CacheMaxSize))
	default:
		return lru.New(lru.WithSize[string, *D.Msg](config.CacheMaxSize), lru.WithStale[string, *D.Msg](true))
	}
}

type Resolvers struct {
	*Resolver
	ProxyResolver  *Resolver
	DirectResolver *Resolver
}

func (rs Resolvers) ClearCache() {
	rs.Resolver.ClearCache()
	rs.ProxyResolver.ClearCache()
	rs.DirectResolver.ClearCache()
}

func (rs Resolvers) ResetConnection() {
	rs.Resolver.ResetConnection()
	rs.ProxyResolver.ResetConnection()
	rs.DirectResolver.ResetConnection()
}

// Bootstrap returns the resolver of the default nameservers, which finds the others.
func (rs Resolvers) Bootstrap() *Resolver {
	return rs.Resolver.defaultResolver
}

func NewResolverFromClient(client dnsClient) *Resolver {
	return &Resolver{
		ipv6:  true,
		main:  []dnsClient{client},
		cache: Config{}.newCache(),
	}
}

func NewResolver(config Config) (rs Resolvers) {
	defaultResolver := &Resolver{
		main:        transform(config.Default, nil),
		cache:       config.newCache(),
		ipv6Timeout: time.Duration(config.IPv6Timeout) * time.Millisecond,
	}

	var nameServerCache []struct {
		NameServer
		dnsClient
	}
	cacheTransform := func(nameserver []NameServer) (result []dnsClient) {
	LOOP:
		for _, ns := range nameserver {
			var dc dnsClient
			for _, nsc := range nameServerCache {
				if nsc.NameServer.Equal(ns) {
					result = append(result, nsc.dnsClient)
					continue LOOP // exact match wins: reuse the wrapped client as-is
				}
				if dc == nil && nsc.NameServer.transportEqual(ns) {
					dc = nsc.dnsClient // reusable raw transport; keep scanning for an exact match
				}
			}
			if dc != nil { // reuse raw transport, re-wrap the client
				dc = rewrapClient(dc, ns.Params)
			} else { // no reusable transport: build from scratch
				built := transform([]NameServer{ns}, defaultResolver)
				if len(built) == 0 {
					continue
				}
				dc = built[0]
			}
			nameServerCache = append(nameServerCache, struct {
				NameServer
				dnsClient
			}{NameServer: ns, dnsClient: dc})
			result = append(result, dc)
		}
		return
	}

	makePolicy := func(policies []Policy) (dnsPolicies []dnsPolicy, clients []dnsClient) {
		known := len(nameServerCache)
		var triePolicy *trie.DomainTrie[[]dnsClient]
		insertPolicy := func(policy dnsPolicy) {
			if triePolicy != nil {
				triePolicy.Optimize()
				dnsPolicies = append(dnsPolicies, domainTriePolicy{triePolicy})
				triePolicy = nil
			}
			if policy != nil {
				dnsPolicies = append(dnsPolicies, policy)
			}
		}

		for _, policy := range policies {
			if policy.Matcher != nil {
				insertPolicy(domainMatcherPolicy{matcher: policy.Matcher, dnsClients: cacheTransform(policy.NameServers)})
			} else {
				if triePolicy == nil {
					triePolicy = trie.New[[]dnsClient]()
				}
				if err := triePolicy.Insert(policy.Domain, cacheTransform(policy.NameServers)); err != nil {
					log.Warnln("[DNS] skip invalid nameserver policy: %s", err)
				}
			}
		}
		insertPolicy(nil)
		for _, nsc := range nameServerCache[known:] {
			clients = append(clients, nsc.dnsClient)
		}
		return
	}

	r := &Resolver{
		ipv6:        config.IPv6,
		main:        cacheTransform(config.Main),
		cache:       config.newCache(),
		ipv6Timeout: time.Duration(config.IPv6Timeout) * time.Millisecond,
	}
	r.policy, r.policyClients = makePolicy(config.Policy)
	r.defaultResolver = defaultResolver
	rs.Resolver = r

	if len(config.ProxyServer) != 0 {
		rs.ProxyResolver = &Resolver{
			ipv6:        config.IPv6,
			main:        cacheTransform(config.ProxyServer),
			cache:       config.newCache(),
			ipv6Timeout: time.Duration(config.IPv6Timeout) * time.Millisecond,
		}
		rs.ProxyResolver.policy, rs.ProxyResolver.policyClients = makePolicy(config.ProxyServerPolicy)
	}

	if len(config.DirectServer) != 0 {
		rs.DirectResolver = &Resolver{
			ipv6:        config.IPv6,
			main:        cacheTransform(config.DirectServer),
			cache:       config.newCache(),
			ipv6Timeout: time.Duration(config.IPv6Timeout) * time.Millisecond,
		}
		if config.DirectFollowPolicy {
			rs.DirectResolver.policy = r.policy
		}
	}

	if len(config.Fallback) != 0 {
		r.fallback = cacheTransform(config.Fallback)
		r.fallbackIPFilters = config.FallbackIPFilter
		r.fallbackDomainFilters = config.FallbackDomainFilter
		r.fallbackLazyQuery = config.FallbackLazyQuery
	}

	return
}

var ParseNameServer func(servers []string) ([]NameServer, error) // define in config/config.go
