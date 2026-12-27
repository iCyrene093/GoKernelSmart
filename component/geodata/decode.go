package geodata

import (
	"bufio"
	"bytes"
	"errors"
	"fmt"
	"io"
	"os"
	"strings"

	"github.com/metacubex/mihomo/common/utils"

	"google.golang.org/protobuf/encoding/protowire"
)

var (
	ErrFailedToReadBytes            = errors.New("failed to read bytes")
	ErrFailedToReadExpectedLenBytes = errors.New("failed to read expected length of bytes")
	ErrInvalidGeodataFile           = errors.New("invalid geodata file")
	ErrInvalidGeodataVarintLength   = errors.New("invalid geodata varint length")
	ErrCodeNotFound                 = errors.New("code not found")
)

func Decode(filename, code string) ([]byte, error) {
	f, err := os.Open(filename)
	if err != nil {
		return nil, fmt.Errorf("failed to open file: %s, base error: %s", filename, err.Error())
	}
	defer func(f *os.File) {
		_ = f.Close()
	}(f)

	return DecodeReader(f, code)
}

func DecodeReader(f io.ReadSeeker, code string) ([]byte, error) {
	return decode(f, code)
}

func DecodeBytes(data []byte, code string) ([]byte, error) {
	return decode(bytes.NewReader(data), code)
}

func decode(f io.ReadSeeker, code string) ([]byte, error) {
	reader := bufio.NewReaderSize(f, 16*1024)
	readError := func(err error) error {
		switch err {
		case io.EOF:
			return ErrCodeNotFound
		case io.ErrUnexpectedEOF:
			return ErrFailedToReadExpectedLenBytes
		default:
			return ErrFailedToReadBytes
		}
	}
	var lengthBytes []byte
	readLength := func() (uint64, error) {
		lengthBytes = lengthBytes[:0]
		for {
			b, err := reader.ReadByte()
			if err != nil {
				return 0, readError(err)
			}
			lengthBytes = append(lengthBytes, b)
			if b < 128 {
				n, size := protowire.ConsumeVarint(lengthBytes)
				if size < 0 {
					return 0, ErrInvalidGeodataVarintLength
				}
				return n, nil
			}
		}
	}
	for {
		b, err := reader.ReadByte()
		if err != nil {
			return nil, readError(err)
		}
		if b != 10 {
			return nil, ErrInvalidGeodataFile
		}
		length, err := readLength()
		if err != nil {
			return nil, err
		}
		b, err = reader.ReadByte()
		if err != nil {
			return nil, readError(err)
		}
		if b != 10 {
			return nil, ErrInvalidGeodataFile
		}
		codeLength, err := readLength()
		if err != nil {
			return nil, err
		}
		if codeLength > length {
			return nil, ErrInvalidGeodataVarintLength
		}
		if codeLength > 1<<16 || length > 1<<32 { // a damaged file
			return nil, ErrInvalidGeodataFile
		}
		name := make([]byte, codeLength)
		if _, err := io.ReadFull(reader, name); err != nil {
			return nil, readError(err)
		}
		prefixLength := 1 + uint64(len(lengthBytes)) + codeLength
		if strings.EqualFold(string(name), code) {
			head := append(append([]byte{10}, lengthBytes...), name...)
			if uint64(len(head)) > length {
				return nil, ErrInvalidGeodataFile
			}
			rest, err := utils.ReadBytes(reader, int64(length)-int64(len(head)))
			if err != nil {
				return nil, readError(err)
			}
			return append(head, rest...), nil
		}
		if prefixLength > length {
			return nil, ErrInvalidGeodataFile
		}
		offset := int64(length) - int64(prefixLength)
		if offset <= int64(reader.Buffered()) {
			_, err = reader.Discard(int(offset))
		} else {
			_, err = f.Seek(offset-int64(reader.Buffered()), io.SeekCurrent)
			reader.Reset(f)
		}
		if err != nil {
			return nil, ErrFailedToReadBytes
		}
	}
}
