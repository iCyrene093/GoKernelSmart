package pool

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestClose(t *testing.T) {
	evicted := 0
	p := New(func(context.Context) (int, error) { return 0, nil }, WithEvict(func(int) { evicted++ }))
	p.Put(1)
	p.Put(2)
	p.Close() // must not wait for more
	assert.Equal(t, 2, evicted)
	p.Put(3)
	assert.Equal(t, 3, evicted)
}
