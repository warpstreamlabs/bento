package httpclient

import (
	"fmt"
	"io"
	"mime"
	"mime/multipart"
	"testing"

	"github.com/warpstreamlabs/bento/public/service"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestSingleMessageHeaders(t *testing.T) {
	spec := service.NewConfigSpec().Field(ConfigField("GET", false))
	parsed, err := spec.ParseYAML(`
url: example.com/foo
headers:
  "Content-Type": "foo"
metadata:
  include_prefixes: [ "more_" ]
`, nil)
	require.NoError(t, err)

	oldConf, err := ConfigFromParsed(parsed)
	require.NoError(t, err)

	reqCreator, err := RequestCreatorFromOldConfig(oldConf, service.MockResources())
	require.NoError(t, err)

	part := service.NewMessage([]byte("hello world"))
	part.MetaSetMut("more_bar", "barvalue")
	part.MetaSetMut("ignore_baz", "bazvalue")

	b := service.MessageBatch{part}

	req, err := reqCreator.Create(b)
	require.NoError(t, err)

	assert.Equal(t, []string{"foo"}, req.Header.Values("Content-Type"))
	assert.Equal(t, []string{"barvalue"}, req.Header.Values("more_bar"))
	assert.Equal(t, []string(nil), req.Header.Values("ignore_baz"))
}

func TestMultipartPartContentTypePerMessage(t *testing.T) {
	spec := service.NewConfigSpec().Field(ConfigField("GET", false))
	parsed, err := spec.ParseYAML(`
url: example.com/foo
headers:
  "Content-Type": '${! meta("ct").not_null() }'
`, nil)
	require.NoError(t, err)

	oldConf, err := ConfigFromParsed(parsed)
	require.NoError(t, err)

	reqCreator, err := RequestCreatorFromOldConfig(oldConf, service.MockResources())
	require.NoError(t, err)

	newBatch := func(cts ...string) service.MessageBatch {
		var b service.MessageBatch
		for i, ct := range cts {
			m := service.NewMessage([]byte(fmt.Sprintf("body-%v", i)))
			if ct != "" {
				m.MetaSetMut("ct", ct)
			}
			b = append(b, m)
		}
		return b
	}

	t.Run("each part gets its own content type in order", func(t *testing.T) {
		req, err := reqCreator.Create(newBatch("text/a", "text/b", "text/c"))
		require.NoError(t, err)

		_, params, err := mime.ParseMediaType(req.Header.Get("Content-Type"))
		require.NoError(t, err)

		mr := multipart.NewReader(req.Body, params["boundary"])
		for i, expCT := range []string{"text/a", "text/b", "text/c"} {
			p, err := mr.NextPart()
			require.NoError(t, err)
			assert.Equal(t, expCT, p.Header.Get("Content-Type"))

			body, err := io.ReadAll(p)
			require.NoError(t, err)
			assert.Equal(t, fmt.Sprintf("body-%v", i), string(body))
		}
		_, err = mr.NextPart()
		assert.Equal(t, io.EOF, err)
	})

	t.Run("a failing interpolation fails the request", func(t *testing.T) {
		_, err := reqCreator.Create(newBatch("text/a", "", "text/c"))
		require.Error(t, err)
	})
}
