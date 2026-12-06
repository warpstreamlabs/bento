package io

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/warpstreamlabs/bento/public/service"
)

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
