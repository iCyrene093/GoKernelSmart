package cachefile

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/fnv"
	"io"
	"os"
	"unsafe"
)

// The file is a tree of pages and a list of those that are free. A disk that loses power may
// have stored only some of the last writes, and then a page can be in use twice, or in use and
// free. bbolt takes what it finds for granted. It ends the process with a panic as soon as it
// writes to such a page, after each start again, or reads in circles.

const (
	pageHeaderSize  = 16
	elementSize     = 16 // of a branch and of a leaf
	bucketSize      = 16
	metaSize        = 64
	branchPage      = 0x01
	leafPage        = 0x02
	freelistPage    = 0x10
	bucketElement   = 0x01
	metaMagic       = 0xED0CDAED
	metaVersion     = 2
	noFreelist      = ^uint64(0)
	maxPageOverflow = 1 << 20 // 4 GiB for one entry
)

var nativeEndian = func() binary.ByteOrder {
	if one := uint16(1); *(*byte)(unsafe.Pointer(&one)) == 1 {
		return binary.LittleEndian
	}
	return binary.BigEndian
}()

type verifier struct {
	file     io.ReaderAt
	pageSize int
	end      uint64 // behind the last page
	used     []bool // by page
}

type pageData struct {
	flags uint16
	count int
	data  []byte // with the header
}

// verifyFile returns an error unless bbolt can use all of the file. Nothing may write to it
// meanwhile.
func verifyFile(path string) error {
	file, err := os.Open(path)
	if err != nil {
		return nil // can't tell
	}
	defer file.Close()
	if err = verify(file); errors.Is(err, errDamaged) {
		return err
	}
	return nil
}

// readAt only calls the file damaged if it ends too early.
func readAt(file io.ReaderAt, b []byte, offset int64) error {
	_, err := file.ReadAt(b, offset)
	if errors.Is(err, io.EOF) {
		return fmt.Errorf("%w: too short", errDamaged)
	}
	return err
}

func verify(file io.ReaderAt) error {
	root, freelist, v, err := readMeta(file)
	if err != nil {
		return err
	}
	if freelist != noFreelist {
		if err = v.freelist(freelist); err != nil {
			return err
		}
	}
	return v.tree(root, nil, nil)
}

// readMeta chooses between the two meta pages like bbolt.
func readMeta(file io.ReaderAt) (root, freelist uint64, v *verifier, err error) {
	var newest uint64
	offsets := []int64{0}
	for shift := 9; shift <= 16; shift++ { // the page size is only known from the first one
		offsets = append(offsets, 1<<shift)
	}
	for i, offset := range offsets {
		b := make([]byte, pageHeaderSize+metaSize)
		if err = readAt(file, b, offset); errors.Is(err, errDamaged) {
			continue
		} else if err != nil {
			return 0, 0, nil, err
		}
		meta := b[pageHeaderSize:]
		checksum := fnv.New64a()
		_, _ = checksum.Write(meta[:metaSize-8])
		if nativeEndian.Uint32(meta) != metaMagic || nativeEndian.Uint32(meta[4:]) != metaVersion ||
			nativeEndian.Uint64(meta[metaSize-8:]) != checksum.Sum64() {
			continue
		}
		pageSize, txid := int(nativeEndian.Uint32(meta[8:])), nativeEndian.Uint64(meta[48:])
		if pageSize < 1<<9 || pageSize > 1<<16 || (i > 0 && int64(pageSize) != offset) || (v != nil && txid <= newest) {
			continue
		}
		newest = txid
		root, freelist = nativeEndian.Uint64(meta[16:]), nativeEndian.Uint64(meta[32:])
		v = &verifier{file: file, pageSize: pageSize, end: nativeEndian.Uint64(meta[40:])}
	}
	if v == nil {
		return 0, 0, nil, fmt.Errorf("%w: no meta page", errDamaged)
	}
	if v.end < 3 || v.end > 1<<36 {
		return 0, 0, nil, fmt.Errorf("%w: %d pages", errDamaged, v.end)
	}
	if err = readAt(file, make([]byte, 1), int64(v.end)*int64(v.pageSize)-1); err != nil {
		return 0, 0, nil, err
	}
	v.used = make([]bool, v.end)
	v.used[0], v.used[1] = true, true
	return root, freelist, v, nil
}

// take marks count pages, each of them must have only one use.
func (v *verifier) take(id, count uint64) error {
	if id >= v.end || count > v.end-id {
		return fmt.Errorf("%w: page %d of %d", errDamaged, id, v.end)
	}
	for ; count > 0; id, count = id+1, count-1 {
		if v.used[id] {
			return fmt.Errorf("%w: page %d is used twice", errDamaged, id)
		}
		v.used[id] = true
	}
	return nil
}

func (v *verifier) read(id uint64) (p pageData, err error) {
	if id >= v.end {
		return p, fmt.Errorf("%w: page %d of %d", errDamaged, id, v.end)
	}
	offset := int64(id) * int64(v.pageSize)
	p.data = make([]byte, v.pageSize)
	if err = readAt(v.file, p.data, offset); err != nil {
		return p, err
	}
	overflow := nativeEndian.Uint32(p.data[12:])
	if nativeEndian.Uint64(p.data) != id || overflow > maxPageOverflow {
		return p, fmt.Errorf("%w: page %d has another one's content", errDamaged, id)
	}
	if err = v.take(id, uint64(overflow)+1); err != nil {
		return p, err
	}
	if overflow > 0 {
		p.data = append(p.data, make([]byte, int(overflow)*v.pageSize)...)
		if err = readAt(v.file, p.data[v.pageSize:], offset+int64(v.pageSize)); err != nil {
			return p, err
		}
	}
	p.flags, p.count = nativeEndian.Uint16(p.data[8:]), int(nativeEndian.Uint16(p.data[10:]))
	return p, nil
}

func (v *verifier) freelist(id uint64) error {
	p, err := v.read(id)
	if err != nil {
		return err
	}
	ids, count := p.data[pageHeaderSize:], uint64(p.count)
	if count == 0xFFFF {
		count, ids = nativeEndian.Uint64(ids), ids[8:]
	}
	if p.flags != freelistPage || count > uint64(len(ids)/8) {
		return fmt.Errorf("%w: freelist", errDamaged)
	}
	for ; count > 0; count, ids = count-1, ids[8:] {
		if err = v.take(nativeEndian.Uint64(ids), 1); err != nil {
			return err
		}
	}
	return nil
}

// tree visits a page and all below it, and the buckets in them. Its first key has to be low, by
// which bbolt finds the entry of the page above again, and all below high, unless these are nil.
func (v *verifier) tree(id uint64, low, high []byte) error {
	p, err := v.read(id)
	if err != nil {
		return err
	}
	switch p.flags {
	case branchPage:
		if p.count == 0 {
			break
		}
		children := make([]uint64, 0, p.count)
		keys := make([][]byte, 0, p.count+1)
		err = elements(p, low, high, func(element []byte) (pos, key, value int) {
			children = append(children, nativeEndian.Uint64(element[8:]))
			return int(nativeEndian.Uint32(element)), int(nativeEndian.Uint32(element[4:])), 0
		}, func(_ int, key, _ []byte) error {
			keys = append(keys, key)
			return nil
		})
		if err != nil {
			return err
		}
		keys = append(keys, high)
		for i, child := range children {
			if err = v.tree(child, keys[i], keys[i+1]); err != nil {
				return err
			}
		}
		return nil
	case leafPage:
		if p.count == 0 && low != nil {
			break // only the first page of a bucket can be empty
		}
		var buckets []uint64
		err = v.leaf(p, low, high, func(root uint64) { buckets = append(buckets, root) })
		if err != nil {
			return err
		}
		p.data = nil
		for _, root := range buckets {
			if err = v.tree(root, nil, nil); err != nil {
				return err
			}
		}
		return nil
	}
	return fmt.Errorf("%w: page %d has type %#x and %d entries", errDamaged, id, p.flags, p.count)
}

// leaf calls bucket with the first page of each bucket, it is nil for a bucket within the page.
func (v *verifier) leaf(p pageData, low, high []byte, bucket func(root uint64)) (err error) {
	var flags []uint32
	sizes := func(element []byte) (pos, key, value int) {
		flags = append(flags, nativeEndian.Uint32(element))
		return int(nativeEndian.Uint32(element[4:])), int(nativeEndian.Uint32(element[8:])), int(nativeEndian.Uint32(element[12:]))
	}
	return elements(p, low, high, sizes, func(i int, _, value []byte) error {
		switch {
		case flags[i] == 0:
			return nil
		case flags[i] != bucketElement || bucket == nil || len(value) < bucketSize:
			return fmt.Errorf("%w: entry with flags %#x", errDamaged, flags[i])
		}
		if root := nativeEndian.Uint64(value); root != 0 {
			bucket(root)
			return nil
		}
		inline := value[bucketSize:]
		if len(inline) < pageHeaderSize || nativeEndian.Uint16(inline[8:]) != leafPage {
			return fmt.Errorf("%w: bucket without a page", errDamaged)
		}
		return v.leaf(pageData{flags: leafPage, count: int(nativeEndian.Uint16(inline[10:])), data: inline}, nil, nil, nil)
	})
}

// elements calls sizes and then visit for each, and checks their keys.
func elements(p pageData, low, high []byte, sizes func(element []byte) (pos, key, value int), visit func(i int, key, value []byte) error) error {
	if pageHeaderSize+p.count*elementSize > len(p.data) {
		return fmt.Errorf("%w: %d entries in a page", errDamaged, p.count)
	}
	for i := 0; i < p.count; i++ {
		begin := pageHeaderSize + i*elementSize
		pos, key, value := sizes(p.data[begin : begin+elementSize])
		entry := p.data[begin:]
		if pos < elementSize || key <= 0 || value < 0 || pos > len(entry) || key > len(entry)-pos || value > len(entry)-pos-key {
			return fmt.Errorf("%w: entry outside of its page", errDamaged)
		}
		name, content := entry[pos:pos+key], entry[pos+key:pos+key+value]
		ordered := bytes.Compare(name, low) > 0
		if i == 0 {
			ordered = low == nil || bytes.Equal(name, low)
		}
		if !ordered || high != nil && bytes.Compare(name, high) >= 0 {
			return fmt.Errorf("%w: entries not in order", errDamaged)
		}
		low = name
		if err := visit(i, name, content); err != nil {
			return err
		}
	}
	return nil
}
