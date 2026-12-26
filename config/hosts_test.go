package config

import (
	"testing"
	"time"
)

func TestParseHostsWildcardLoop(t *testing.T) {
	// The map order decides which entry is seen first, so try several times.
	done := make(chan struct{})
	go func() {
		defer close(done)
		for i := 0; i < 50; i++ {
			_, _ = parseHosts(&RawConfig{Hosts: map[string]any{
				"*.example.com": "cdn.example.com",
				"www.test":      "x.example.com",
				"other.test":    "www.test",
			}})
		}
	}()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("parseHosts doesn't return")
	}
}
