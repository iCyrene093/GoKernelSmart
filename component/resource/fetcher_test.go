package resource

import (
	"context"
	"errors"
	"testing"

	"github.com/metacubex/mihomo/common/utils"
	P "github.com/metacubex/mihomo/constant/provider"

	"github.com/stretchr/testify/require"
)

// unreadableVehicle has a path that exists but can't be read.
type unreadableVehicle struct {
	FileVehicle
	err error
}

func (v *unreadableVehicle) Type() P.VehicleType { return P.HTTP }

func (v *unreadableVehicle) Read(context.Context, utils.HashType) ([]byte, utils.HashType, error) {
	if v.err != nil {
		return nil, utils.HashType{}, v.err
	}
	buf := []byte("contents")
	return buf, utils.MakeHash(buf), nil
}

func (v *unreadableVehicle) Write([]byte) error { return errors.New("unwritable") }

func TestInitialUnreadableFile(t *testing.T) {
	parser := func(buf []byte) (string, error) { return string(buf), nil }
	vehicle := &unreadableVehicle{FileVehicle: FileVehicle{path: t.TempDir()}}
	f := NewFetcher[string]("test", 0, vehicle, nil, parser, nil)
	defer f.Close()
	contents, err := f.Initial()
	require.NoError(t, err)
	require.Equal(t, "contents", contents)

	vehicle = &unreadableVehicle{FileVehicle: FileVehicle{path: t.TempDir()}, err: errors.New("offline")}
	f = NewFetcher[string]("test", 0, vehicle, nil, parser, nil)
	defer f.Close()
	_, err = f.Initial()
	require.ErrorIs(t, err, vehicle.err)
}
