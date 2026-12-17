package value

import (
	"errors"
	"math"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestIToBytes(t *testing.T) {
	vb := IToBytes(uint64(12345))
	assert.Equal(t, "12345", string(vb))

	vb = IToBytes(true)
	assert.Equal(t, "true", string(vb))

	vb = IToBytes(float64(1.2345))
	assert.Equal(t, "1.2345", string(vb))

	vb = IToBytes(float64(1.234567891234567891234567))
	assert.Equal(t, "1.234567891234568", string(vb))

	vb = IToBytes(float64(1.23 * 4.567 * 1_000_000_000))
	assert.Equal(t, "5.61741e+09", string(vb))
}

func TestIGetByteSize(t *testing.T) {
	n, err := IGetByteSize("1024")
	require.NoError(t, err)
	assert.Equal(t, uint64(1024), n)

	n, err = IGetByteSize("1 KB")
	require.NoError(t, err)
	assert.Equal(t, uint64(1000), n)

	n, err = IGetByteSize("1 KiB")
	require.NoError(t, err)
	assert.Equal(t, uint64(1024), n)

	n, err = IGetByteSize("64MiB")
	require.NoError(t, err)
	assert.Equal(t, uint64(64*1024*1024), n)

	n, err = IGetByteSize("1.5 GB")
	require.NoError(t, err)
	assert.Equal(t, uint64(1_500_000_000), n)

	n, err = IGetByteSize(uint8(255))
	require.NoError(t, err)
	assert.Equal(t, uint64(255), n)

	n, err = IGetByteSize(uint64(math.MaxUint64))
	require.NoError(t, err)
	assert.Equal(t, uint64(math.MaxUint64), n)

	_, err = IGetByteSize("")
	assert.Error(t, err)

	_, err = IGetByteSize("-1")
	assert.Error(t, err)

	_, err = IGetByteSize("lots")
	assert.Error(t, err)

	n, err = IGetByteSize(int64(42))
	require.NoError(t, err)
	assert.Equal(t, uint64(42), n)

	_, err = IGetByteSize(-1)
	assert.Error(t, err)

	_, err = IGetByteSize(true)
	assert.Error(t, err)
}

func TestIToInt(t *testing.T) {
	for _, test := range []struct {
		in          any
		out         int64
		errContains string
	}{
		{
			in:  123.0,
			out: 123,
		},
		{
			in:          123.456,
			errContains: "contains decimals and therefore cannot be cast as a",
		},
		{
			in:  "123",
			out: 123,
		},
		{
			in:  MaxInt,
			out: int64(MaxInt),
		},
		{
			in:  MinInt,
			out: MinInt,
		},
		{
			in:          float64(MaxInt) + 10000,
			errContains: "value is too large to be cast as a",
		},
		{
			in:          float64(MinInt) - 10000,
			errContains: "value is too small to be cast as a",
		},
	} {
		i, err := IToInt(test.in)
		if test.errContains != "" {
			require.Error(t, err, "value: %v", i)
			assert.Contains(t, err.Error(), test.errContains)
		} else {
			require.NoError(t, err)
			assert.Equal(t, test.out, i)
		}
	}
}

func TestErrorUnwrap(t *testing.T) {
	derr := &DetailedError{
		err: &DetailedError{
			err: errors.New("foo"),
		},
	}

	err := derr.Unwrap()

	_, ok := err.(*DetailedError)
	assert.False(t, ok)
	assert.Equal(t, "foo", err.Error())
}
