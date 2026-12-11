package pure_test

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/warpstreamlabs/bento/internal/component/testutil"
	"github.com/warpstreamlabs/bento/internal/manager/mock"
	"github.com/warpstreamlabs/bento/internal/message"
)

func jsonSchemaV2Results(t *testing.T, conf string, inputs ...string) []error {
	t.Helper()

	pConf, err := testutil.ProcessorFromYAML(conf)
	require.NoError(t, err)

	proc, err := mock.NewManager().NewProcessor(pConf)
	require.NoError(t, err)

	errs := make([]error, 0, len(inputs))
	for _, input := range inputs {
		msgs, res := proc.ProcessBatch(context.Background(), message.Batch{message.NewPart([]byte(input))})
		require.NoError(t, res)
		require.Len(t, msgs, 1)
		require.Len(t, msgs[0], 1)

		// The payload passes through untouched whatever the verdict.
		assert.Equal(t, input, string(msgs[0][0].AsBytes()))
		errs = append(errs, msgs[0][0].ErrorGet())
	}
	return errs
}

func TestJSONSchemaV2Inline(t *testing.T) {
	errs := jsonSchemaV2Results(t, `
json_schema_v2:
  schema: |
    {
      "$schema": "http://json-schema.org/draft-07/schema#",
      "type": "object",
      "properties": {
        "firstName": { "type": "string" },
        "age": { "type": "integer", "minimum": 0 }
      }
    }
`,
		`{"firstName":"John","age":21}`,
		`{"firstName":"John","age":-21}`,
		`{"firstName":5}`,
		`not json`,
	)

	assert.NoError(t, errs[0])
	require.Error(t, errs[1])
	assert.Contains(t, errs[1].Error(), "/age")
	assert.NotContains(t, errs[1].Error(), "inline://")
	require.Error(t, errs[2])
	assert.Contains(t, errs[2].Error(), "/firstName")
	assert.Error(t, errs[3])
}

// Each schema here loads in the json_schema processor too, which then skips
// the keyword under test and accepts the second input.
func TestJSONSchemaV2Enforces2020Keywords(t *testing.T) {
	tests := []struct {
		name    string
		body    string
		valid   string
		invalid string
	}{
		{
			name:    "ref siblings",
			body:    `"$defs": { "positive": { "type": "integer", "minimum": 0 } }, "properties": { "n": { "$ref": "#/$defs/positive", "maximum": 10 } }`,
			valid:   `{"n":5}`,
			invalid: `{"n":50}`,
		},
		{
			name:    "prefixItems",
			body:    `"properties": { "pair": { "prefixItems": [ { "type": "string" }, { "type": "integer" } ] } }`,
			valid:   `{"pair":["x",1]}`,
			invalid: `{"pair":[1,"x"]}`,
		},
		{
			name:    "unevaluatedProperties",
			body:    `"properties": { "a": { "type": "string" } }, "unevaluatedProperties": false`,
			valid:   `{"a":"ok"}`,
			invalid: `{"a":"ok","extra":1}`,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			errs := jsonSchemaV2Results(t, fmt.Sprintf(`
json_schema_v2:
  schema: |
    { "$schema": "https://json-schema.org/draft/2020-12/schema", "type": "object", %v }
`, tt.body), tt.valid, tt.invalid)

			assert.NoError(t, errs[0])
			assert.Error(t, errs[1])
		})
	}
}

// A schema without `$schema` is read as draft-07, where keywords next to a
// `$ref` do not apply, matching the json_schema processor.
func TestJSONSchemaV2UndeclaredDraft(t *testing.T) {
	errs := jsonSchemaV2Results(t, `
json_schema_v2:
  schema: |
    {
      "definitions": { "positive": { "type": "integer", "minimum": 0 } },
      "type": "object",
      "properties": { "n": { "$ref": "#/definitions/positive", "maximum": 10 } }
    }
`, `{"n":50}`, `{"n":-1}`)

	assert.NoError(t, errs[0])
	assert.Error(t, errs[1])
}

func TestJSONSchemaV2RelativePath(t *testing.T) {
	sFileName := filepath.Join(t.TempDir(), "foo")
	require.NoError(t, os.WriteFile(sFileName, []byte(`{
  "$schema": "https://json-schema.org/draft/2020-12/schema",
  "type": "object",
  "properties": { "age": { "type": "integer", "minimum": 0 } }
}`), 0o600))

	cwd, err := os.Getwd()
	require.NoError(t, err)

	sFileName, err = filepath.Rel(cwd, sFileName)
	require.NoError(t, err)

	errs := jsonSchemaV2Results(t, fmt.Sprintf(`
json_schema_v2:
  schema_path: file://%v
`, sFileName), `{"age":21}`, `{"age":-21}`)

	assert.NoError(t, errs[0])
	assert.Error(t, errs[1])
}

func TestJSONSchemaV2ConfigErrors(t *testing.T) {
	tests := []struct {
		name    string
		conf    string
		wantErr string
	}{
		{
			name:    "no schema",
			conf:    `json_schema_v2: {}`,
			wantErr: "either schema or schema_path must be provided",
		},
		{
			name:    "path without scheme",
			conf:    `json_schema_v2: { schema_path: ./schema.json }`,
			wantErr: "must start with file://, http:// or https://",
		},
		{
			name:    "unsupported scheme",
			conf:    `json_schema_v2: { schema_path: "ftp://example.com/schema.json" }`,
			wantErr: "must start with file://, http:// or https://",
		},
		{
			name:    "missing file",
			conf:    `json_schema_v2: { schema_path: "file://path_does_not_exist" }`,
			wantErr: "failed to load JSON schema definition",
		},
		{
			name:    "not json",
			conf:    `json_schema_v2: { schema: "{" }`,
			wantErr: "failed to load JSON schema definition",
		},
		{
			// Draft-04 spelling in a schema declaring no draft, which
			// json_schema accepts.
			name:    "draft-04 spelling without $schema",
			conf:    `json_schema_v2: { schema: '{"minimum":0,"exclusiveMinimum":true}' }`,
			wantErr: "failed to load JSON schema definition",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			conf, err := testutil.ProcessorFromYAML(tt.conf)
			require.NoError(t, err)

			_, err = mock.NewManager().NewProcessor(conf)
			require.Error(t, err)
			assert.Contains(t, err.Error(), tt.wantErr)
		})
	}
}
