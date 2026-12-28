package dns

import (
	"context"
	"errors"
	"testing"
	"time"

	D "github.com/miekg/dns"
	"github.com/stretchr/testify/require"
)

// A server that can't handle the query is often the fastest.
func TestBatchExchangeUnusableAnswer(t *testing.T) {
	const slow = 50 * time.Millisecond
	for name, tt := range map[string]struct {
		clients []dnsClient
		rcode   int
		ip      string
		fails   bool
	}{
		"another one knows it":     {[]dnsClient{&slowClient{rcode: D.RcodeFormatError}, &slowClient{delay: slow, ip: "192.0.2.1"}}, D.RcodeSuccess, "192.0.2.1", false},
		"another one knows it too": {[]dnsClient{&slowClient{delay: slow, ip: "192.0.2.1"}, &slowClient{rcode: D.RcodeNotImplemented}}, D.RcodeSuccess, "192.0.2.1", false},
		"unknown name":             {[]dnsClient{&slowClient{rcode: D.RcodeNotImplemented}, &slowClient{delay: slow}}, D.RcodeNameError, "", false},
		"the others fail":          {[]dnsClient{&slowClient{rcode: D.RcodeNotImplemented}, &slowClient{delay: slow, err: errors.New("fail")}}, D.RcodeNotImplemented, "", false},
		"only one":                 {[]dnsClient{&slowClient{rcode: D.RcodeFormatError}}, D.RcodeFormatError, "", false},
		"refused":                  {[]dnsClient{&slowClient{rcode: D.RcodeRefused}}, 0, "", true},
	} {
		tt := tt
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			msg, _, err := batchExchange(context.Background(), tt.clients, new(D.Msg).SetQuestion("host.example.", D.TypeA))
			if tt.fails {
				require.Error(t, err)
				return
			}
			require.NoError(t, err)
			require.Equal(t, tt.rcode, msg.Rcode)
			if tt.ip != "" {
				require.Equal(t, tt.ip, msgToIP(msg)[0].String())
			}
		})
	}
}
