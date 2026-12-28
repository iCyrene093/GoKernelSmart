package dns

import (
	"context"
	"testing"

	D "github.com/miekg/dns"
	"github.com/stretchr/testify/require"
)

func TestRCodeDoesNotMutateSharedQuery(t *testing.T) {
	q := new(D.Msg).SetQuestion("example.org.", D.TypeA)
	clients := []dnsClient{&slowClient{ip: "192.0.2.1"}, newRCodeClient("refused")}
	resp, cache, err := batchExchange(context.Background(), clients, q)
	require.NoError(t, err)
	require.False(t, cache)
	require.True(t, resp.Response)
	require.Equal(t, D.RcodeRefused, resp.Rcode)
	require.False(t, q.Response)
	require.Equal(t, D.RcodeSuccess, q.Rcode)
}
