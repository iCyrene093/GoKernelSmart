package net

import (
	"testing"
	"time"
)

func TestStarvedWatch(t *testing.T) {
	var limit StarvedLimit
	now := time.Unix(1000, 0)
	reads := true
	run := func(w *StarvedWatch, received *uint64, perStream uint64, streams int) (after time.Duration) {
		start := now
		for i := 0; i < streams; i++ {
			now = now.Add(time.Second)
			if w.Open(now, *received) {
				return now.Sub(start)
			}
			*received += perStream
			if reads {
				w.Read()
			}
		}
		return 0
	}

	w, received := limit.Watch(), uint64(0)
	if run(&w, &received, 0, 100) != 0 {
		t.Fatal("starved without a connection")
	}
	received = 5000
	if run(&w, &received, 3000, 1000) != 0 {
		t.Fatal("starved although every stream got its data")
	}
	first := run(&w, &received, 200, 100)
	if first < starvedMinWindow || first > starvedMinWindow+3*time.Second {
		t.Fatal("not found in time", first)
	}
	// The next connection is not better, so it is not the path.
	w, received = limit.Watch(), 5000
	if second := run(&w, &received, 200, 100); second < 2*starvedMinWindow {
		t.Fatal("no backoff", second)
	}
	// It works again.
	run(&w, &received, 50000, 100)
	if again := run(&w, &received, 200, 100); again == 0 || again > starvedMinWindow+3*time.Second {
		t.Fatal("the backoff stayed", again)
	}
	// Acknowledgements and UDP add up, but no stream gets anything.
	run(&w, &received, 50000, 100)
	reads = false
	if silent := run(&w, &received, 3000, 100); silent == 0 || silent > starvedMinWindow+3*time.Second {
		t.Fatal("silent streams not noticed", silent)
	}
	// Many streams at once have not had the time to get anything.
	w, received = limit.Watch(), 5000
	for i := 0; i < 1000; i++ {
		if w.Open(now, received) {
			t.Fatal("starved at once")
		}
	}
}
