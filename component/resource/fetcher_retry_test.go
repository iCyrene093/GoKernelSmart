package resource

import (
	"testing"
	"time"

	"github.com/metacubex/mihomo/common/utils"

	"github.com/stretchr/testify/require"
)

func TestRetryInterval(t *testing.T) {
	f := NewFetcher[int]("test", 24*time.Hour, NewFileVehicle("unused"), nil, nil, nil)
	require.Equal(t, 24*time.Hour, f.retryInterval())
	f.backoff.AddAttempt()
	require.Equal(t, 20*time.Second, f.retryInterval())
	for i := 0; i < 30; i++ {
		f.backoff.AddAttempt()
	}
	require.Equal(t, maxFirstRetryInterval, f.retryInterval(), "nothing to use yet")
	f.hash = utils.MakeHash([]byte("contents"))
	require.Equal(t, 24*time.Hour, f.retryInterval(), "the old contents are still there")
	f.backoff.Reset()
	require.Equal(t, 24*time.Hour, f.retryInterval())
}
