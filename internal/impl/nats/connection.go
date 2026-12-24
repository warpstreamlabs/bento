package nats

import (
	"context"
	"crypto/tls"
	"fmt"
	"strings"
	"time"

	"github.com/nats-io/nats.go"

	"github.com/warpstreamlabs/bento/public/service"
)

// I've split the connection fields into two, which allows us to put tls and
// auth further down the fields stack. This is literally just polish for the
// docs.
func connectionHeadFields() []*service.ConfigField {
	return connectionHeadFieldsWithInboxPrefix(service.NewStringField("inbox_prefix").
		Description("An optional custom prefix for inbox subjects created by this connection. Request/reply and JetStream operations use `<prefix>.<random>` instead of the default `_INBOX.<random>`, allowing permissions to be scoped to `<prefix>.>`. Pre-provisioned JetStream push consumers continue to use their configured delivery subject.").
		Optional().
		Advanced().
		Example("_INBOX.hydraulics.my_flow.consumer"))
}

func natsStreamConnectionHeadFields() []*service.ConfigField {
	return connectionHeadFieldsWithInboxPrefix(service.NewStringField("inbox_prefix").
		Description("Custom inbox prefixes are not supported by NATS Streaming. This field must be omitted or empty.").
		Optional().
		Advanced())
}

func connectionHeadFieldsWithInboxPrefix(inboxPrefixField *service.ConfigField) []*service.ConfigField {
	return []*service.ConfigField{
		service.NewStringListField("urls").
			Description("A list of URLs to connect to. If an item of the list contains commas it will be expanded into multiple URLs.").
			Example([]string{"nats://127.0.0.1:4222"}).
			Example([]string{"nats://username:password@127.0.0.1:4222"}),
		inboxPrefixField,
	}
}

func connectionTailFields() []*service.ConfigField {
	return []*service.ConfigField{
		service.NewTLSToggledField("tls"),
		authFieldSpec(),
	}
}

type connectionDetails struct {
	label       string
	logger      *service.Logger
	tlsConf     *tls.Config
	authConf    authConfig
	fs          *service.FS
	urls        string
	inboxPrefix string
}

func connectionDetailsFromParsed(conf *service.ParsedConfig, mgr *service.Resources) (c connectionDetails, err error) {
	c.label = mgr.Label()
	c.fs = mgr.FS()
	c.logger = mgr.Logger()

	var urlList []string
	if urlList, err = conf.FieldStringList("urls"); err != nil {
		return
	}
	c.urls = strings.Join(urlList, ",")

	if conf.Contains("inbox_prefix") {
		if c.inboxPrefix, err = conf.FieldString("inbox_prefix"); err != nil {
			return
		}
		if c.inboxPrefix != "" {
			if err = validateInboxPrefix(c.inboxPrefix); err != nil {
				return
			}
		}
	}

	var tlsEnabled bool
	if c.tlsConf, tlsEnabled, err = conf.FieldTLSToggled("tls"); err != nil {
		return
	}
	if !tlsEnabled {
		c.tlsConf = nil
	}

	if c.authConf, err = AuthFromParsedConfig(conf.Namespace("auth")); err != nil {
		return
	}
	return
}

func validateInboxPrefix(prefix string) error {
	if prefix == "" || strings.ContainsAny(prefix, "*> \t\r\n\f") ||
		strings.HasPrefix(prefix, ".") || strings.HasSuffix(prefix, ".") || strings.Contains(prefix, "..") {
		return fmt.Errorf("invalid inbox_prefix %q: must be a non-empty literal NATS subject prefix without wildcards, whitespace, empty tokens, or a trailing dot", prefix)
	}
	return nil
}

func (c *connectionDetails) get(_ context.Context, extraOpts ...nats.Option) (*nats.Conn, error) {
	var opts []nats.Option
	if c.tlsConf != nil {
		opts = append(opts, nats.Secure(c.tlsConf))
	}
	opts = append(opts, nats.Name(c.label))
	if c.inboxPrefix != "" {
		opts = append(opts, nats.CustomInboxPrefix(c.inboxPrefix))
	}
	opts = append(opts, errorHandlerOption(c.logger))
	opts = append(opts, authConfToOptions(c.authConf, c.fs)...)
	// Detect dead connections within ~60s (2 pings × 30s) instead of the
	// 4-minute default. Unlimited reconnects so streams recover automatically
	// from extended NATS outages without giving up.
	opts = append(opts, nats.PingInterval(30*time.Second))
	opts = append(opts, nats.MaxReconnects(-1))
	opts = append(opts, extraOpts...)
	return nats.Connect(c.urls, opts...)
}
