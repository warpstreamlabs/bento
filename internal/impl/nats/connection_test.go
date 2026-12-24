package nats

import (
	"fmt"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/warpstreamlabs/bento/public/service"
)

func TestConnectionInboxPrefix(t *testing.T) {
	spec := service.NewConfigSpec().
		Fields(connectionHeadFields()...).
		Fields(connectionTailFields()...)

	for _, test := range []struct {
		name   string
		config string
		prefix string
	}{
		{
			name:   "default",
			config: "urls: [ nats://localhost:4222 ]",
		},
		{
			name:   "explicit empty preserves default",
			config: "urls: [ nats://localhost:4222 ]\ninbox_prefix: \"\"",
		},
		{
			name:   "scoped prefix",
			config: "urls: [ nats://localhost:4222 ]\ninbox_prefix: _INBOX.hydraulics.flow.consumer",
			prefix: "_INBOX.hydraulics.flow.consumer",
		},
		{
			name:   "existing request reply style",
			config: "urls: [ nats://localhost:4222 ]\ninbox_prefix: _INBOX_joe",
			prefix: "_INBOX_joe",
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			conf, err := spec.ParseYAML(test.config, nil)
			require.NoError(t, err)

			details, err := connectionDetailsFromParsed(conf, service.MockResources())
			require.NoError(t, err)
			assert.Equal(t, test.prefix, details.inboxPrefix)
		})
	}
}

func TestRequestReplyEmptyInboxPrefixCompatibility(t *testing.T) {
	conf, err := natsRequestReplyConfig().ParseYAML(`
urls: [ nats://localhost:4222 ]
subject: test.subject
inbox_prefix: ""
`, nil)
	require.NoError(t, err)

	details, err := connectionDetailsFromParsed(conf, service.MockResources())
	require.NoError(t, err)
	assert.Empty(t, details.inboxPrefix)
}

func TestConnectionInboxPrefixValidation(t *testing.T) {
	spec := service.NewConfigSpec().
		Fields(connectionHeadFields()...).
		Fields(connectionTailFields()...)

	for _, prefix := range []string{
		".",
		"_INBOX.",
		"._INBOX",
		"_INBOX..hydraulics",
		"_INBOX.*",
		"_INBOX.>",
		"_INBOX.hydraulics.*.consumer",
		"_INBOX hydraulics",
		"_INBOX\thydraulics",
		"_INBOX\fhydraulics",
		"_INBOX\rhydraulics",
		"_INBOX\nhydraulics",
	} {
		t.Run(fmt.Sprintf("%q", prefix), func(t *testing.T) {
			conf, err := spec.ParseYAML(fmt.Sprintf("urls: [ nats://localhost:4222 ]\ninbox_prefix: %q", prefix), nil)
			require.NoError(t, err)

			_, err = connectionDetailsFromParsed(conf, service.MockResources())
			require.ErrorContains(t, err, "invalid inbox_prefix")
		})
	}
}
