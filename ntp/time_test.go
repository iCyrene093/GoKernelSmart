package ntp

import (
	"testing"
	"time"
)

func TestOffsetOfSteppedClock(t *testing.T) {
	const year = 365 * 24 * time.Hour
	defer SetOffset(0)
	type step struct{ ahead, want time.Duration }
	for name, test := range map[string]struct {
		offset, ahead time.Duration
		steps         []step
	}{
		"steady":        {5 * time.Hour, 0, []step{{0, 5 * time.Hour}, {time.Second, 5 * time.Hour}}},
		"set right":     {57 * year, 0, []step{{57*year + 3*time.Second, -3 * time.Second}, {57*year + 3*time.Second, -3 * time.Second}}},
		"then slept":    {57 * year, 0, []step{{57 * year, 0}, {57*year + 8*time.Hour, 0}}},
		"slept":         {57 * year, time.Hour, []step{{9 * time.Hour, 57 * year}, {57*year + 9*time.Hour, 0}}},
		"was in future": {-8 * time.Hour, 0, []step{{-8 * time.Hour, 0}}},
		"set wrong":     {time.Second, 0, []step{{-year, year + time.Second}, {0, time.Second}}},
	} {
		setOffset(test.offset, test.ahead)
		for i, step := range test.steps {
			if got := offsetAt(step.ahead); got != step.want {
				t.Errorf("%s %d: offset %s instead of %s", name, i, got, step.want)
			}
		}
	}

	SetOffset(time.Hour)
	if d := Now().Sub(time.Now()) - time.Hour; d < -time.Minute || d > time.Minute {
		t.Errorf("off by %s", d)
	}
	if GetOffset() != time.Hour {
		t.Error(GetOffset())
	}
	SetOffset(0)
	if d := time.Until(Now()); d < -time.Minute || d > time.Minute || GetOffset() != 0 {
		t.Errorf("off by %s", d)
	}
}
