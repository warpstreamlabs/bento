package io

import (
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/warpstreamlabs/bento/internal/filepath/ifs"
	"github.com/warpstreamlabs/bento/public/service"
)

var errCloseFailed = errors.New("close failed")

// closeFailFS wraps the OS filesystem and returns a file whose Close fails
// after a successful write. Network filesystems can report a failed write only
// when the file is closed.
type closeFailFS struct {
	ifs.FS
}

func (f closeFailFS) OpenFile(name string, flag int, perm fs.FileMode) (fs.File, error) {
	file, err := f.FS.OpenFile(name, flag, perm)
	if err != nil {
		return nil, err
	}
	return closeFailFile{File: file}, nil
}

type closeFailFile struct {
	fs.File
}

func (f closeFailFile) Write(p []byte) (int, error) {
	w, ok := f.File.(io.Writer)
	if !ok {
		return 0, errors.New("file is not writable")
	}
	return w.Write(p)
}

func (f closeFailFile) Close() error {
	err := f.File.Close()
	return errors.Join(err, errCloseFailed)
}

func TestFileWriterAllBytesReturnsCloseError(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "out.bin")

	env := service.NewEnvironment()
	env.UseFS(service.NewFS(closeFailFS{FS: ifs.OS()}))
	sb := env.NewStreamBuilder()
	require.NoError(t, sb.AddOutputYAML(fmt.Sprintf(`
file:
  path: %q
  codec: all-bytes
`, path)))
	produce, err := sb.AddProducerFunc()
	require.NoError(t, err)
	strm, err := sb.Build()
	require.NoError(t, err)

	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	t.Cleanup(func() {
		_ = strm.StopWithin(5 * time.Second)
	})

	done := make(chan struct{})
	go func() {
		defer close(done)
		_ = strm.Run(ctx)
	}()

	require.ErrorIs(t, produce(ctx, service.NewMessage([]byte("payload"))), errCloseFailed)

	got, err := os.ReadFile(path)
	require.NoError(t, err)
	require.Equal(t, "payload", string(got))
	cancel()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("stream did not stop")
	}
}

func TestFileWriterAllBytesWritesMessage(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "out.bin")
	interp, err := service.NewInterpolatedString(path)
	require.NoError(t, err)

	writer, err := newFileWriter(interp, "all-bytes", service.MockResources())
	require.NoError(t, err)
	t.Cleanup(func() {
		require.NoError(t, writer.Close(t.Context()))
	})

	require.NoError(t, writer.Write(t.Context(), service.NewMessage([]byte("payload"))))

	got, err := os.ReadFile(path)
	require.NoError(t, err)
	require.Equal(t, "payload", string(got))
}

func TestFileWriterLinesKeepsHandleAcrossWrites(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "out.txt")
	interp, err := service.NewInterpolatedString(path)
	require.NoError(t, err)

	writer, err := newFileWriter(interp, "lines", service.MockResources())
	require.NoError(t, err)
	t.Cleanup(func() {
		require.NoError(t, writer.Close(t.Context()))
	})

	require.NoError(t, writer.Write(t.Context(), service.NewMessage([]byte("first"))))
	require.NotNil(t, writer.handle)
	require.NoError(t, writer.Write(t.Context(), service.NewMessage([]byte("second"))))
	require.NotNil(t, writer.handle)

	got, err := os.ReadFile(path)
	require.NoError(t, err)
	require.Equal(t, "first\nsecond\n", string(got))
}

func TestFileWriterReopensAfterOpenFailure(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "output.txt")
	interpolatedPath, err := service.NewInterpolatedString(`${! meta("path") }`)
	require.NoError(t, err)
	writer, err := newFileWriter(interpolatedPath, "lines", service.MockResources())
	require.NoError(t, err)
	t.Cleanup(func() {
		require.NoError(t, writer.Close(t.Context()))
	})

	write := func(path, line string) error {
		msg := service.NewMessage([]byte(line))
		msg.MetaSetMut("path", path)
		return writer.Write(t.Context(), msg)
	}

	require.NoError(t, write(path, "first"))
	require.Error(t, write(dir, "discarded"))
	require.NoError(t, write(path, "second"))

	content, err := os.ReadFile(path)
	require.NoError(t, err)
	require.Equal(t, "first\nsecond\n", string(content))
}
