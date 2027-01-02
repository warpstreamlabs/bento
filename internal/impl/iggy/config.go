// Package iggy contains the Apache Iggy input and output.
package iggy

import (
	"errors"
	"fmt"
	"math"
	"net"

	"github.com/warpstreamlabs/bento/public/service"
)

type connection struct {
	address                   string
	username, password, token string
	tls, tlsSkipVerify        bool
	tlsCAFile, tlsServerName  string
	stream                    string
	createTopics              bool
	partitions                uint32
}

func connectionFields() []*service.ConfigField {
	return []*service.ConfigField{
		service.NewStringField("address").
			Description("The host and port of the server's TCP listener.").
			Default("localhost:8090"),
		service.NewStringField("username").
			Description("The user to sign in with. Set either `username` and `password` or `token`.").
			Default(""),
		service.NewStringField("password").
			Description("The password of the user.").
			Secret().Default(""),
		service.NewStringField("token").
			Description("A personal access token to sign in with instead of a user.").
			Secret().Default(""),
		service.NewObjectField("tls",
			service.NewBoolField("enabled").
				Description("Whether to connect with TLS.").
				Default(false),
			service.NewStringField("root_cas_file").
				Description("The path of the CA certificate that signed the server's certificate. The system's CAs are used when it is empty.").
				Default(""),
			service.NewStringField("server_name").
				Description("The name to check the server's certificate against. The host of `address` is used when it is empty.").
				Default(""),
			service.NewBoolField("skip_cert_verify").
				Description("Whether to accept any server certificate.").
				Default(false),
		).Description("TLS settings.").Advanced(),
		service.NewStringField("stream").
			Description("The Iggy stream that holds the topic."),
		service.NewBoolField("create_topics").
			Description("Whether to create the stream and the topic when they are missing.").
			Default(true).Advanced(),
		service.NewIntField("partitions").
			Description("The partition count of a topic that this component creates.").
			Default(1).Advanced(),
	}
}

func parseConnection(conf *service.ParsedConfig) (*connection, error) {
	var (
		c          connection
		partitions int
		errs       []error
	)
	text := func(to *string, path ...string) {
		value, err := conf.FieldString(path...)
		*to = value
		errs = append(errs, err)
	}
	flag := func(to *bool, path ...string) {
		value, err := conf.FieldBool(path...)
		*to = value
		errs = append(errs, err)
	}
	text(&c.address, "address")
	text(&c.username, "username")
	text(&c.password, "password")
	text(&c.token, "token")
	flag(&c.tls, "tls", "enabled")
	text(&c.tlsCAFile, "tls", "root_cas_file")
	text(&c.tlsServerName, "tls", "server_name")
	flag(&c.tlsSkipVerify, "tls", "skip_cert_verify")
	text(&c.stream, "stream")
	flag(&c.createTopics, "create_topics")
	partitions, err := conf.FieldInt("partitions")
	if err = errors.Join(append(errs, err)...); err != nil {
		return nil, err
	}

	if _, _, err := net.SplitHostPort(c.address); err != nil {
		return nil, fmt.Errorf("address must be host:port: %w", err)
	}
	user := c.username != "" || c.password != ""
	switch {
	case user && c.token != "":
		return nil, errors.New("set either username and password or token, not both")
	case !user && c.token == "":
		return nil, errors.New("username and password or token is required")
	case user && (c.username == "" || c.password == ""):
		return nil, errors.New("username and password must be set together")
	}
	if !c.tls && (c.tlsCAFile != "" || c.tlsServerName != "" || c.tlsSkipVerify) {
		// Without this check the password would go out in the clear unnoticed.
		return nil, errors.New("the tls settings need tls.enabled")
	}
	if c.stream == "" {
		return nil, errors.New("stream must not be empty")
	}
	if partitions < 1 || partitions > math.MaxUint32 {
		return nil, errors.New("partitions must be at least 1")
	}
	c.partitions = uint32(partitions)
	return &c, nil
}
