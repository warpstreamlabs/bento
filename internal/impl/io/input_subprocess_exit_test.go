package io

import (
	"bufio"
	"context"
	"errors"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/warpstreamlabs/bento/internal/component"
	"github.com/warpstreamlabs/bento/public/service"
)

// The test binary runs itself as the subprocess.
func TestSubprocessHelper(t *testing.T) {
	switch os.Getenv("BENTO_TEST_SUBPROCESS") {
	case "fail":
		_, _ = os.Stdout.WriteString("foo\n")
		os.Exit(3)
	case "long_line":
		_, _ = os.Stdout.WriteString("foo\n" + strings.Repeat("x", 1<<20) + "\nbar\n")
		os.Exit(0)
	case "long_stderr_line":
		_, _ = os.Stderr.WriteString(strings.Repeat("x", 1<<20) + "\n")
		_, _ = os.Stderr.WriteString("more\n")
		_, _ = os.Stdout.WriteString("foo\nbar\n")
		os.Exit(0)
	}
}

func readSubprocessUntilEnd(t *testing.T, mode string) (msgs []string, errs []error) {
	t.Helper()
	t.Setenv("BENTO_TEST_SUBPROCESS", mode)

	conf, err := subprocInputSpec().ParseYAML("name: '"+os.Args[0]+"'\nargs: [ '-test.run=^TestSubprocessHelper$' ]", nil)
	require.NoError(t, err)
	reader, err := newSubprocessReaderFromParsed(conf)
	require.NoError(t, err)

	ctx, done := context.WithTimeout(context.Background(), 10*time.Second)
	defer done()
	defer func() { _ = reader.Close(ctx) }()
	require.NoError(t, reader.Connect(ctx))

	for {
		batch, _, err := reader.ReadBatch(ctx)
		require.NoError(t, ctx.Err(), "the input did not end")
		if errors.Is(err, service.ErrEndOfInput) || errors.Is(err, component.ErrTypeClosed) {
			return msgs, errs
		}
		if err != nil {
			errs = append(errs, err)
			continue
		}
		b, err := batch[0].AsBytes()
		require.NoError(t, err)
		msgs = append(msgs, string(b))
	}
}

func TestSubprocessReportsFailure(t *testing.T) {
	msgs, errs := readSubprocessUntilEnd(t, "fail")
	assert.Equal(t, []string{"foo"}, msgs)
	require.Len(t, errs, 1)
	assert.EqualError(t, errs[0], "subprocess failed: exit status 3")
}

func TestSubprocessEndsAfterTooLongMessage(t *testing.T) {
	msgs, errs := readSubprocessUntilEnd(t, "long_line")
	assert.Equal(t, []string{"foo"}, msgs)
	require.NotEmpty(t, errs)
	assert.ErrorIs(t, errs[0], bufio.ErrTooLong)
}

func TestSubprocessContinuesAfterTooLongStderrLine(t *testing.T) {
	msgs, errs := readSubprocessUntilEnd(t, "long_stderr_line")
	assert.Equal(t, []string{"foo", "bar"}, msgs)
	require.Len(t, errs, 1)
	assert.ErrorIs(t, errs[0], bufio.ErrTooLong)
}
