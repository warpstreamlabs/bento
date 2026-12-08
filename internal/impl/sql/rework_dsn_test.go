package sql

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestReworkDSNClickhouseCredentials(t *testing.T) {
	for _, test := range []struct {
		name   string
		input  string
		output string
	}{
		{
			name:   "username and password",
			input:  "tcp://localhost:9000?username=foo&password=bar&database=baz",
			output: "clickhouse://foo:bar@localhost:9000/baz",
		},
		{
			name:   "username only",
			input:  "tcp://localhost:9000?username=foo&database=baz",
			output: "clickhouse://foo@localhost:9000/baz",
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			output, err := reworkDSN("clickhouse", test.input)
			require.NoError(t, err)
			assert.Equal(t, test.output, output)
		})
	}
}
