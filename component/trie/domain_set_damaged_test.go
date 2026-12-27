package trie

import (
	"bytes"
	"fmt"
	"math/rand"
	"testing"
)

func randomDomainSet(r *rand.Rand) (*DomainSet, []string) {
	var builder DomainSetBuilder
	var domains []string
	for i := r.Intn(200); i >= 0; i-- {
		domain := fmt.Sprintf("%s%d.%c.com", []string{"", "+.", "*.", "."}[r.Intn(4)], r.Intn(1000), 'a'+rune(r.Intn(3)))
		if builder.Insert(domain) == nil {
			domains = append(domains, domain)
		}
	}
	return builder.Build(), domains
}

func useDomainSet(set *DomainSet) {
	for _, domain := range []string{"a.com", "1.a.com", "x.y.500.b.com", "com", ""} {
		set.Has(domain)
	}
	n := 0
	set.Foreach(func(string) bool { n++; return n < 1000 })
}

func TestReadDomainSetBinIntact(t *testing.T) {
	r := rand.New(rand.NewSource(1))
	for i := 0; i < 500; i++ {
		set, _ := randomDomainSet(r)
		var buffer bytes.Buffer
		if err := set.WriteBin(&buffer); err != nil {
			t.Fatal(err)
		}
		restored, err := ReadDomainSetBin(&buffer)
		if err != nil {
			t.Fatal(i, err)
		}
		want, got := []string{}, []string{}
		set.Foreach(func(key string) bool { want = append(want, key); return true })
		restored.Foreach(func(key string) bool { got = append(got, key); return true })
		if fmt.Sprint(want) != fmt.Sprint(got) {
			t.Fatal(i, "different domains")
		}
	}
}

// A damaged file must be refused or be safe to use.
func TestReadDomainSetBinDamaged(t *testing.T) {
	r := rand.New(rand.NewSource(1))
	for i := 0; i < 3000; i++ {
		set, _ := randomDomainSet(r)
		var buffer bytes.Buffer
		if err := set.WriteBin(&buffer); err != nil {
			t.Fatal(err)
		}
		data := buffer.Bytes()
		for n := r.Intn(3); n >= 0; n-- {
			data[r.Intn(len(data))] ^= 1 << r.Intn(8)
		}
		if r.Intn(4) == 0 {
			data = data[:r.Intn(len(data))]
		}
		if restored, err := ReadDomainSetBin(bytes.NewReader(data)); err == nil {
			useDomainSet(restored)
		}
	}
	// the length of the leaves
	set, _ := randomDomainSet(r)
	var buffer bytes.Buffer
	_ = set.WriteBin(&buffer)
	data := buffer.Bytes()
	data[3] = 1
	if _, err := ReadDomainSetBin(bytes.NewReader(data)); err == nil {
		t.Fatal("accepted a set without an end")
	}
}
