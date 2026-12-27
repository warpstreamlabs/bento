package io_test

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"strconv"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/warpstreamlabs/bento/internal/component/testutil"
	"github.com/warpstreamlabs/bento/internal/manager/mock"
	"github.com/warpstreamlabs/bento/internal/message"
)

func TestFileDirectory(t *testing.T) {
	tmpDir := t.TempDir()

	tmpInnerDir, err := os.MkdirTemp(tmpDir, "bento_inner")
	require.NoError(t, err)

	tmpFile, err := os.CreateTemp(tmpDir, "f1*.txt")
	require.NoError(t, err)

	_, err = tmpFile.WriteString("foo")
	require.NoError(t, err)

	err = tmpFile.Close()
	require.NoError(t, err)

	err = os.Chtimes(tmpFile.Name(), mockTime(), mockTime())
	require.NoError(t, err)

	tmpFileTwo, err := os.CreateTemp(tmpInnerDir, "f2*.txt")
	require.NoError(t, err)

	_, err = tmpFileTwo.WriteString("bar")
	require.NoError(t, err)

	err = tmpFileTwo.Close()
	require.NoError(t, err)

	err = os.Chtimes(tmpFileTwo.Name(), mockTime(), mockTime())
	require.NoError(t, err)

	expFiles := map[string]*os.File{
		"foo": tmpFile,
		"bar": tmpFileTwo,
	}
	exp := map[string]struct{}{
		"foo": {},
		"bar": {},
	}
	act := map[string]struct{}{}

	conf, err := testutil.InputFromYAML(fmt.Sprintf(`
file:
  paths:
    - "%v/*.txt"
    - "%v/**/*.txt"
  scanner:
    to_the_end: {}
`, tmpDir, tmpDir))
	require.NoError(t, err)

	i, err := mock.NewManager().NewInput(conf)
	require.NoError(t, err)

	for range exp {
		var tran message.Transaction
		var open bool
		select {
		case tran, open = <-i.TransactionChan():
			assert.True(t, open)
		case <-time.After(time.Second):
			t.Fatal("timed out")
		}

		res := tran.Payload.Get(0)
		resStr := string(res.AsBytes())
		if _, exists := act[resStr]; exists {
			t.Errorf("Received duplicate message: %v", resStr)
		}
		assertValidMetaData(t, res, expFiles[resStr])
		act[resStr] = struct{}{}

		require.NoError(t, tran.Ack(context.Background(), nil))
	}

	var open bool
	select {
	case _, open = <-i.TransactionChan():
	case <-time.After(time.Second):
		t.Fatal("timed out")
	}
	assert.False(t, open)

	if !reflect.DeepEqual(exp, act) {
		t.Errorf("Wrong result: %v != %v", act, exp)
	}
}

func TestFileRetriesNacksAfterEndOfInput(t *testing.T) {
	path := filepath.Join(t.TempDir(), "in.txt")
	require.NoError(t, os.WriteFile(path, []byte("foo\nbar\n"), 0o644))

	conf, err := testutil.InputFromYAML(fmt.Sprintf(`
file:
  paths: [ "%v" ]
`, path))
	require.NoError(t, err)

	i, err := mock.NewManager().NewInput(conf)
	require.NoError(t, err)

	readNext := func() (message.Transaction, bool) {
		t.Helper()
		select {
		case tran, open := <-i.TransactionChan():
			return tran, open
		case <-time.After(time.Second * 5):
			t.Fatal("timed out")
		}
		return message.Transaction{}, false
	}

	var pending []message.Transaction
	for range 2 {
		tran, open := readNext()
		require.True(t, open)
		pending = append(pending, tran)
	}

	// Let the input find the end of the file while both are still in flight.
	select {
	case <-i.TransactionChan():
		t.Fatal("expected nothing more to be read")
	case <-time.After(time.Millisecond * 100):
	}

	require.NoError(t, pending[0].Ack(t.Context(), nil))
	require.NoError(t, pending[1].Ack(t.Context(), errors.New("nope")))

	tran, open := readNext()
	require.True(t, open, "input closed without retrying the rejected message")
	assert.Equal(t, "bar", string(tran.Payload.Get(0).AsBytes()))
	require.NoError(t, tran.Ack(t.Context(), nil))

	_, open = readNext()
	assert.False(t, open)
}

func TestFileDirectoryDeprecated(t *testing.T) {
	tmpDir := t.TempDir()

	tmpInnerDir, err := os.MkdirTemp(tmpDir, "bento_inner")
	require.NoError(t, err)

	tmpFile, err := os.CreateTemp(tmpDir, "f1*.txt")
	require.NoError(t, err)

	_, err = tmpFile.WriteString("foo")
	require.NoError(t, err)

	err = tmpFile.Close()
	require.NoError(t, err)

	err = os.Chtimes(tmpFile.Name(), mockTime(), mockTime())
	require.NoError(t, err)

	tmpFileTwo, err := os.CreateTemp(tmpInnerDir, "f2*.txt")
	require.NoError(t, err)

	_, err = tmpFileTwo.WriteString("bar")
	require.NoError(t, err)

	err = tmpFileTwo.Close()
	require.NoError(t, err)

	err = os.Chtimes(tmpFileTwo.Name(), mockTime(), mockTime())
	require.NoError(t, err)

	expFiles := map[string]*os.File{
		"foo": tmpFile,
		"bar": tmpFileTwo,
	}
	exp := map[string]struct{}{
		"foo": {},
		"bar": {},
	}
	act := map[string]struct{}{}

	conf, err := testutil.InputFromYAML(fmt.Sprintf(`
file:
  paths:
    - "%v/*.txt"
    - "%v/**/*.txt"
  codec: all-bytes
`, tmpDir, tmpDir))
	require.NoError(t, err)

	i, err := mock.NewManager().NewInput(conf)
	require.NoError(t, err)

	for range exp {
		var tran message.Transaction
		var open bool
		select {
		case tran, open = <-i.TransactionChan():
			assert.True(t, open)
		case <-time.After(time.Second):
			t.Fatal("timed out")
		}

		res := tran.Payload.Get(0)
		resStr := string(res.AsBytes())
		if _, exists := act[resStr]; exists {
			t.Errorf("Received duplicate message: %v", resStr)
		}
		assertValidMetaData(t, res, expFiles[resStr])
		act[resStr] = struct{}{}

		require.NoError(t, tran.Ack(context.Background(), nil))
	}

	var open bool
	select {
	case _, open = <-i.TransactionChan():
	case <-time.After(time.Second):
		t.Fatal("timed out")
	}
	assert.False(t, open)

	if !reflect.DeepEqual(exp, act) {
		t.Errorf("Wrong result: %v != %v", act, exp)
	}
}

func assertValidMetaData(t *testing.T, res *message.Part, tmpFile *os.File) {
	assert.Equal(t, tmpFile.Name(), res.MetaGetStr("path"))
	assert.Equal(t, mockTime().Format(time.RFC3339), res.MetaGetStr("mod_time"))
	assert.Equal(t, strconv.Itoa(int(mockTime().Unix())), res.MetaGetStr("mod_time_unix"))
}

func mockTime() time.Time {
	return time.Date(2015, 8, 25, 23, 23, 0, 0, time.UTC)
}
