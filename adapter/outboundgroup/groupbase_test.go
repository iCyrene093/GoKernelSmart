package outboundgroup

import (
	"context"
	"errors"
	"testing"
	"time"

	C "github.com/metacubex/mihomo/constant"

	"github.com/stretchr/testify/require"
)

func newFailureGroup(testTimeout, maxFailedTimes int) (*GroupBase, chan struct{}, func(error)) {
	gb := &GroupBase{testTimeout: testTimeout, maxFailedTimes: maxFailedTimes}
	gb.Base = NewGroupBase(GroupBaseOption{Name: "test", Type: C.Fallback}).Base
	tested := make(chan struct{}, 100)
	return gb, tested, func(err error) {
		gb.onDialFailed(C.Vless, err, func() { tested <- struct{}{} })
		time.Sleep(15 * time.Millisecond)
	}
}

// The attempts of a single client over a dead proxy are further apart than the window.
func TestSlowFailuresTriggerHealthCheck(t *testing.T) {
	_, tested, fail := newFailureGroup(5, 3)
	for i := 0; i < 2; i++ {
		fail(errors.New("timeout"))
	}
	require.Empty(t, tested)
	fail(errors.New("timeout"))
	require.NotEmpty(t, tested)
}

func TestAnsweredDialEndsRow(t *testing.T) {
	gb, tested, fail := newFailureGroup(5, 3)
	for i := 0; i < 5; i++ {
		fail(errors.New("timeout"))
		fail(errors.New("timeout"))
		gb.onDialAnswered()
	}
	for i := 0; i < 5; i++ {
		fail(context.Canceled)
	}
	require.Empty(t, tested)
}
