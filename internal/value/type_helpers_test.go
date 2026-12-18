package value

import (
	"encoding/json"
	"errors"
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

func TestIGetTimestamp(t *testing.T) {
	for _, test := range []struct {
		in    any
		secs  int64
		nsecs int64
	}{
		{in: int64(1761048000), secs: 1761048000},
		{in: 1761048000.0, secs: 1761048000},
		{in: 1761048000.123, secs: 1761048000, nsecs: 123000000},
		{in: 1597405526.123456, secs: 1597405526, nsecs: 123456000},
		{in: 0.5, secs: 0, nsecs: 500000000},
		{in: -1.5, secs: -2, nsecs: 500000000},
		{in: json.Number("1761048000.123"), secs: 1761048000, nsecs: 123000000},
	} {
		ts, err := IGetTimestamp(test.in)
		require.NoError(t, err, "value: %v", test.in)
		assert.Equal(t, test.secs, ts.Unix(), "value: %v", test.in)
		assert.Equal(t, test.nsecs, int64(ts.Nanosecond()), "value: %v", test.in)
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
