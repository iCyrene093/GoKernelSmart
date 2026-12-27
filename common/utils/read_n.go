package utils

import "io"

// ReadN reads n items one after another. The memory it takes follows what is there to
// read instead of n, which a damaged file can hold any number for.
func ReadN[T any](n int64, read func(item *T) error) ([]T, error) {
	c := n
	if c > 4096 {
		c = 4096
	}
	items := make([]T, 0, c)
	for ; n > 0; n-- {
		var item T
		if err := read(&item); err != nil {
			return nil, err
		}
		items = append(items, item)
	}
	return append(make([]T, 0, len(items)), items...), nil
}

// ReadBytes is ReadN for bytes.
func ReadBytes(r io.Reader, n int64) ([]byte, error) {
	b, err := io.ReadAll(io.LimitReader(r, n))
	if err == nil && int64(len(b)) < n {
		err = io.ErrUnexpectedEOF
	}
	if err != nil {
		return nil, err
	}
	return append(make([]byte, 0, len(b)), b...), nil
}
