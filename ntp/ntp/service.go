package ntp

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/metacubex/mihomo/component/dialer"
	"github.com/metacubex/mihomo/component/proxydialer"
	"github.com/metacubex/mihomo/component/resolver"
	C "github.com/metacubex/mihomo/constant"
	"github.com/metacubex/mihomo/log"
	mihomoNtp "github.com/metacubex/mihomo/ntp"

	M "github.com/metacubex/sing/common/metadata"
	"github.com/metacubex/sing/common/ntp"
)

const (
	minRetryDelay = 5 * time.Second
	maxRetryDelay = time.Minute
	stepInterval  = 10 * time.Second // how often to look whether something else set the clock
	maxStratum    = 16               // of a server that isn't synchronized itself
)

var errUnsynchronized = errors.New("the server isn't synchronized itself")

var globalSrv *Service
var globalMu sync.Mutex

type Service struct {
	server         M.Socksaddr
	bootstrap      resolver.Resolver
	dialer         proxydialer.SingDialer
	ticker         *time.Ticker
	ctx            context.Context
	cancel         context.CancelFunc
	syncSystemTime bool
}

// ReCreateNTPService needs a bootstrap resolver that works with a wrong clock, or nil. Nameservers
// with TLS don't, so the name of the NTP server that would correct it was never found.
func ReCreateNTPService(server string, interval time.Duration, dialerProxy string, tunnel C.Tunnel, syncSystemTime bool, bootstrap resolver.Resolver) {
	globalMu.Lock()
	defer globalMu.Unlock()
	if globalSrv != nil {
		globalSrv.Stop()
		globalSrv = nil
	}
	if server == "" || interval <= 0 {
		mihomoNtp.SetOffset(0)
		return
	}
	ctx, cancel := context.WithCancel(context.Background())
	var cDialer C.Dialer = dialer.NewDialer()
	if dialerProxy != "" {
		cDialer = proxydialer.NewByName(dialerProxy, tunnel)
	}
	globalSrv = &Service{
		server:         M.ParseSocksaddr(server),
		bootstrap:      bootstrap,
		dialer:         proxydialer.NewSingDialer(cDialer),
		ticker:         time.NewTicker(interval * time.Minute),
		ctx:            ctx,
		cancel:         cancel,
		syncSystemTime: syncSystemTime,
	}
	globalSrv.Start()
}

func (srv *Service) Start() {
	log.Infoln("NTP service start, sync system time is %t", srv.syncSystemTime)
	go srv.loopUpdate()
}

func (srv *Service) Stop() {
	log.Infoln("NTP service stop")
	srv.cancel()
}

// setOffset ignores a service that was replaced: its last update may end after
// the first one of the new service.
func (srv *Service) setOffset(offset time.Duration) {
	globalMu.Lock()
	defer globalMu.Unlock()
	if globalSrv == srv {
		mihomoNtp.SetOffset(offset)
	}
}

func (srv *Service) update() error {
	var response *ntp.Response
	var err error
	for i := 0; i < 3; i++ {
		ahead := mihomoNtp.Ahead()
		response, err = srv.exchange()
		if srv.ctx.Err() != nil {
			return nil
		}
		if err == nil && response.Stratum == 0 {
			err = fmt.Errorf("refused by the server: %s", response.KissCode) // without the time
		}
		if err == nil && mihomoNtp.Stepped(ahead, mihomoNtp.Ahead()) {
			err = errors.New("the system clock was set meanwhile")
		}
		if err != nil {
			continue
		}
		offset := response.ClockOffset
		if offset > time.Duration(0) {
			log.Infoln("System clock is ahead of NTP time by %s", offset)
		} else if offset < time.Duration(0) {
			log.Infoln("System clock is behind NTP time by %s", -offset)
		}
		if response.Stratum >= maxStratum || response.Leap == ntp.LeapNotInSync {
			// It may have started with the wrong date, too. Ask again soon.
			srv.setOffset(offset)
			return errUnsynchronized
		}
		if srv.syncSystemTime {
			timeNow := response.Time
			syncErr := setSystemTime(timeNow)
			if syncErr == nil {
				offset = 0 // the system clock is right now, don't correct it twice
				log.Infoln("Sync system time success: %s", timeNow.Local().Format(ntp.TimeLayout))
			} else {
				log.Errorln("Write time to system: %s", syncErr)
				srv.syncSystemTime = false
			}
		}
		srv.setOffset(offset)
		return nil
	}
	return err
}

func (srv *Service) exchange() (*ntp.Response, error) {
	response, err := ntp.Exchange(srv.ctx, srv.dialer, srv.server)
	if err == nil || srv.bootstrap == nil || !srv.server.IsFqdn() || srv.ctx.Err() != nil {
		return response, err
	}
	ctx, cancel := context.WithTimeout(srv.ctx, resolver.DefaultDNSTimeout)
	defer cancel()
	ip, lookupErr := resolver.ResolveIPv4WithResolver(ctx, srv.server.Fqdn, srv.bootstrap)
	if lookupErr != nil {
		return nil, err
	}
	return ntp.Exchange(srv.ctx, srv.dialer, M.SocksaddrFrom(ip, srv.server.Port))
}

func (srv *Service) loopUpdate() {
	defer srv.ticker.Stop()
	stepTicker := time.NewTicker(stepInterval)
	defer stepTicker.Stop()
	retryDelay := minRetryDelay
	for {
		// The network is often not up yet when the service starts, and TLS fails
		// as long as the clock is wrong, so don't wait a whole interval to retry.
		var retry <-chan time.Time
		if err := srv.update(); err != nil {
			log.Warnln("Sync time failed: %s", err)
			retry = time.After(retryDelay)
			if retryDelay *= 2; retryDelay > maxRetryDelay {
				retryDelay = maxRetryDelay
			}
		} else {
			retryDelay = minRetryDelay
		}
		ahead := mihomoNtp.Ahead()
	WAIT:
		for {
			select {
			case <-srv.ctx.Done():
				return
			case <-srv.ticker.C:
				break WAIT
			case <-retry:
				break WAIT
			case <-stepTicker.C:
				if mihomoNtp.Stepped(ahead, mihomoNtp.Ahead()) {
					break WAIT
				}
			}
		}
	}
}
