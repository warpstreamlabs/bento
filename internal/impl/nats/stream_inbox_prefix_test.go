package nats

import (
	"fmt"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/warpstreamlabs/bento/public/service"
)

func TestNatsStreamInboxPrefixUnsupported(t *testing.T) {
	for _, test := range []struct {
		name   string
		spec   *service.ConfigSpec
		fields string
		parse  func(*service.ParsedConfig) error
	}{
		{
			name: "input",
			spec: siSpec(),
			fields: `
cluster_id: test-cluster
subject: test.subject
`,
			parse: func(conf *service.ParsedConfig) error {
				_, err := siConfigFromParsed(conf, service.MockResources())
				return err
			},
		},
		{
			name: "output",
			spec: soSpec(),
			fields: `
cluster_id: test-cluster
subject: test.subject
`,
			parse: func(conf *service.ParsedConfig) error {
				_, err := soConfigFromParsed(conf, service.MockResources())
				return err
			},
		},
	} {
		for _, prefix := range []string{"", "_INBOX.hydraulics.flow.consumer"} {
			t.Run(fmt.Sprintf("%s/%q", test.name, prefix), func(t *testing.T) {
				conf, err := test.spec.ParseYAML(fmt.Sprintf(`
urls: [ nats://localhost:4222 ]
inbox_prefix: %q
%s
`, prefix, test.fields), nil)
				require.NoError(t, err)

				err = test.parse(conf)
				if prefix == "" {
					require.NoError(t, err)
				} else {
					require.EqualError(t, err, "inbox_prefix is not supported by nats_stream; leave it unset or empty")
				}
			})
		}
	}
}
