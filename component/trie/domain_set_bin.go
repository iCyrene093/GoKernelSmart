package trie

import (
	"encoding/binary"
	"errors"
	"io"
	"math/bits"

	"github.com/metacubex/mihomo/common/utils"
)

// valid reports whether the bitmaps and the labels belong together, without which a
// lookup would read out of their bounds.
//
// The labelBitmap has a zero for each label, that is for each node but the first one, and
// after the labels of a node a one. The unused bits at the end of it are zeros.
func (ss *DomainSet) valid() bool {
	nodes := 0
	for _, w := range ss.labelBitmap {
		nodes += bits.OnesCount64(w)
	}
	if nodes != len(ss.labels)+1 {
		return false
	}
	end := nodes + len(ss.labels) // the bits in use
	if (end+63)>>6 != len(ss.labelBitmap) || getBit(ss.labelBitmap, end-1) == 0 {
		return false
	}
	// A child comes after its parent, or a lookup could run in circles. The k-th label
	// leads to the node k+1, so it must be of a node up to k.
	node, label := 0, 0
	for i := 0; i < end; i++ {
		if getBit(ss.labelBitmap, i) != 0 {
			node++
		} else {
			if node > label {
				return false
			}
			label++
		}
	}
	if node != nodes { // some of the ones are behind the end
		return false
	}
	// The last node has no children and is a leaf, so the leaves reach up to it.
	return len(ss.leaves) == (nodes+63)>>6
}

func (ss *DomainSet) WriteBin(w io.Writer) (err error) {
	// version
	_, err = w.Write([]byte{1})
	if err != nil {
		return err
	}

	// leaves
	err = binary.Write(w, binary.BigEndian, int64(len(ss.leaves)))
	if err != nil {
		return err
	}
	for _, d := range ss.leaves {
		err = binary.Write(w, binary.BigEndian, d)
		if err != nil {
			return err
		}
	}

	// labelBitmap
	err = binary.Write(w, binary.BigEndian, int64(len(ss.labelBitmap)))
	if err != nil {
		return err
	}
	for _, d := range ss.labelBitmap {
		err = binary.Write(w, binary.BigEndian, d)
		if err != nil {
			return err
		}
	}

	// labels
	err = binary.Write(w, binary.BigEndian, int64(len(ss.labels)))
	if err != nil {
		return err
	}
	_, err = w.Write(ss.labels)
	if err != nil {
		return err
	}

	return nil
}

func ReadDomainSetBin(r io.Reader) (ds *DomainSet, err error) {
	// version
	version := make([]byte, 1)
	_, err = io.ReadFull(r, version)
	if err != nil {
		return nil, err
	}
	if version[0] != 1 {
		return nil, errors.New("version is invalid")
	}

	ds = &DomainSet{}
	var length int64

	// leaves
	err = binary.Read(r, binary.BigEndian, &length)
	if err != nil {
		return nil, err
	}
	if length < 1 {
		return nil, errors.New("length is invalid")
	}
	readUint64 := func(d *uint64) error { return binary.Read(r, binary.BigEndian, d) }
	ds.leaves, err = utils.ReadN(length, readUint64)
	if err != nil {
		return nil, err
	}

	// labelBitmap
	err = binary.Read(r, binary.BigEndian, &length)
	if err != nil {
		return nil, err
	}
	if length < 1 {
		return nil, errors.New("length is invalid")
	}
	ds.labelBitmap, err = utils.ReadN(length, readUint64)
	if err != nil {
		return nil, err
	}

	// labels
	err = binary.Read(r, binary.BigEndian, &length)
	if err != nil {
		return nil, err
	}
	if length < 1 {
		return nil, errors.New("length is invalid")
	}
	ds.labels, err = utils.ReadBytes(r, length)
	if err != nil {
		return nil, err
	}

	if !ds.valid() {
		return nil, errors.New("domain set is damaged")
	}
	ds.init()
	return ds, nil
}
