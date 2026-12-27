package smart

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestNodeBlockedAfterClockSetBack(t *testing.T) {
	const now, hour = 1_800_000_000, 3600
	require.False(t, (&NodeState{}).Blocked(now))
	require.False(t, (&NodeState{BlockedUntil: now}).Blocked(now))
	require.True(t, (&NodeState{BlockedUntil: now + 12*60}).Blocked(now))
	require.False(t, (&NodeState{BlockedUntil: now + 8*hour}).Blocked(now))
}
