package iggy

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/warpstreamlabs/bento/public/service"
)

func TestConnectionConfig(t *testing.T) {
	const user = "stream: s\nusername: iggy\npassword: iggy\n"
	for name, test := range map[string]struct{ yaml, err string }{
		"user":            {user, ""},
		"token":           {"stream: s\ntoken: t", ""},
		"TLS":             {user + "tls: {enabled: true, skip_cert_verify: true}", ""},
		"no port":         {user + "address: iggy", "host:port"},
		"no auth":         {"stream: s", "is required"},
		"both auth":       {user + "token: t", "not both"},
		"no password":     {"stream: s\nusername: iggy", "set together"},
		"TLS without TLS": {user + "tls: {root_cas_file: ca.pem}", "need tls.enabled"},
		"no stream":       {"stream: ''\ntoken: t", "stream must not be empty"},
		"no partitions":   {user + "partitions: 0", "at least 1"},
	} {
		t.Run(name, func(t *testing.T) {
			conf, err := service.NewConfigSpec().Fields(connectionFields()...).ParseYAML(test.yaml, nil)
			require.NoError(t, err)
			_, err = parseConnection(conf)
			if test.err == "" {
				require.NoError(t, err)
			} else {
				require.ErrorContains(t, err, test.err)
			}
		})
	}
}
