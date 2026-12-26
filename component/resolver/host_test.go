package resolver

import (
	"net/netip"
	"testing"
	"time"

	"github.com/metacubex/mihomo/component/trie"
)

func testHosts(t *testing.T, entries map[string]string) Hosts {
	t.Helper()
	tree := trie.New[HostValue]()
	for domain, target := range entries {
		value, err := NewHostValue([]string{target})
		if err != nil {
			t.Fatal(err)
		}
		if err = tree.Insert(domain, value); err != nil {
			t.Fatal(err)
		}
	}
	return NewHosts(tree)
}

func TestHostsSearchLoop(t *testing.T) {
	hosts := testHosts(t, map[string]string{
		"*.example.com": "cdn.example.com",
		"self.test":     "self.test",
		"a.test":        "b.test",
		"b.test":        "a.test",
		"start.test":    "middle.test",
		"middle.test":   "end.test",
		"end.test":      "192.0.2.1",
	})

	done := make(chan struct{})
	go func() {
		defer close(done)
		for domain, want := range map[string]string{
			"x.example.com":   "cdn.example.com",
			"cdn.example.com": "cdn.example.com",
			"self.test":       "self.test",
		} {
			value, ok := hosts.Search(domain, false)
			if ok || value == nil || value.Domain != want {
				t.Errorf("%s: got %v %v", domain, value, ok)
			}
		}
		if value, ok := hosts.Search("a.test", false); ok || value == nil || !value.IsDomain {
			t.Errorf("a.test: got %v %v", value, ok)
		}
		if value, ok := hosts.Search("start.test", false); !ok || len(value.IPs) != 1 || value.IPs[0] != netip.MustParseAddr("192.0.2.1") {
			t.Errorf("start.test: got %v %v", value, ok)
		}
		if value, ok := hosts.Search("start.test", true); !ok || value.Domain != "middle.test" {
			t.Errorf("start.test as domain: got %v %v", value, ok)
		}
	}()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("Search doesn't return")
	}
}
