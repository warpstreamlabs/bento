package pure_test

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/warpstreamlabs/bento/internal/component/testutil"
	"github.com/warpstreamlabs/bento/internal/manager/mock"
	"github.com/warpstreamlabs/bento/internal/message"
)

func TestJSONSchemaExternalSchemaRelativePath(t *testing.T) {
	schema := `{
  "$id": "https://example.com/person.schema.json",
  "$schema": "http://json-schema.org/draft-07/schema#",
  "title": "Person",
  "type": "object",
  "properties": {
    "firstName": {
      "type": "string",
      "description": "The person's first name."
    },
    "lastName": {
      "type": "string",
      "description": "The person's last name."
    },
    "age": {
      "description": "Age in years which must be equal to or greater than zero.",
      "type": "integer",
      "minimum": 0
    }
  }
}`

	tmpDir := t.TempDir()

	sFileName := filepath.Join(tmpDir, "foo")
	require.NoError(t, os.WriteFile(sFileName, []byte(schema), 0o777))

	cwd, err := os.Getwd()
	require.NoError(t, err)

	sFileName, err = filepath.Rel(cwd, sFileName)
	require.NoError(t, err)

	conf, err := testutil.ProcessorFromYAML(fmt.Sprintf(`
json_schema:
  schema_path: file://%v
`, sFileName))
	require.NoError(t, err)

	c, err := mock.NewManager().NewProcessor(conf)
	require.NoError(t, err)

	msgs, _ := c.ProcessBatch(context.Background(), message.Batch{
		message.NewPart([]byte(`{"firstName":"John","lastName":"Doe","age":21}`)),
	})
	require.Len(t, msgs, 1)

	assert.Equal(t, `{"firstName":"John","lastName":"Doe","age":21}`, string(msgs[0][0].AsBytes()))
	assert.NoError(t, msgs[0][0].ErrorGet())
}

func TestJSONSchemaExternalSchemaCheck(t *testing.T) {
	schema := `{
  "$id": "https://example.com/person.schema.json",
  "$schema": "http://json-schema.org/draft-07/schema#",
  "title": "Person",
  "type": "object",
  "properties": {
    "firstName": {
      "type": "string",
      "description": "The person's first name."
    },
    "lastName": {
      "type": "string",
      "description": "The person's last name."
    },
    "age": {
      "description": "Age in years which must be equal to or greater than zero.",
      "type": "integer",
      "minimum": 0
    }
  }
}`

	tmpDir := t.TempDir()

	sFileName := filepath.Join(tmpDir, "foo")
	require.NoError(t, os.WriteFile(sFileName, []byte(schema), 0o777))

	type fields struct {
		schemaPath string
	}
	tests := []struct {
		name   string
		fields fields
		arg    [][]byte
		output string
		err    string
	}{
		{
			name: "schema match",
			fields: fields{
				schemaPath: fmt.Sprintf("file://%s", sFileName),
			},
			arg: [][]byte{
				[]byte(`{"firstName":"John","lastName":"Doe","age":21}`),
			},
			output: `{"firstName":"John","lastName":"Doe","age":21}`,
		},
		{
			name: "schema no match",
			fields: fields{
				schemaPath: fmt.Sprintf("file://%s", sFileName),
			},
			arg: [][]byte{
				[]byte(`{"firstName":"John","lastName":"Doe","age":-20}`),
			},
			output: `{"firstName":"John","lastName":"Doe","age":-20}`,
			err:    `age must be greater than or equal to 0`,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			conf, err := testutil.ProcessorFromYAML(fmt.Sprintf(`
json_schema:
  schema_path: '%v'
`, tt.fields.schemaPath))
			require.NoError(t, err)

			c, err := mock.NewManager().NewProcessor(conf)
			if err != nil {
				t.Error(err)
				return
			}
			msgs, _ := c.ProcessBatch(context.Background(), message.QuickBatch(tt.arg))

			if len(msgs) != 1 {
				t.Fatalf("Test '%v' did not succeed", tt.name)
			}

			if exp, act := tt.output, string(message.GetAllBytes(msgs[0])[0]); exp != act {
				t.Errorf("Wrong result '%v': %v != %v", tt.name, act, exp)
			}
			_ = msgs[0].Iter(func(i int, part *message.Part) error {
				act := part.ErrorGet()
				if act != nil && act.Error() != tt.err {
					t.Errorf("Wrong error message '%v': %v != %v", tt.name, act, tt.err)
				}
				return nil
			})
		})
	}
}

func TestJSONSchemaInlineSchemaCheck(t *testing.T) {
	schemaDef := `{
  "$id": "https://example.com/person.schema.json",
  "$schema": "http://json-schema.org/draft-07/schema#",
  "title": "Person",
  "type": "object",
  "properties": {
    "firstName": {
      "type": "string",
      "description": "The person's first name."
    },
    "lastName": {
      "type": "string",
      "description": "The person's last name."
    },
    "age": {
      "description": "Age in years which must be equal to or greater than zero.",
      "type": "integer",
      "minimum": 0
    }
  }
}`

	type fields struct {
		schema string
		part   int
	}
	tests := []struct {
		name   string
		fields fields
		arg    [][]byte
		output string
		err    string
	}{
		{
			name: "schema match",
			fields: fields{
				schema: schemaDef,
				part:   0,
			},
			arg: [][]byte{
				[]byte(`{"firstName":"John","lastName":"Doe","age":21}`),
			},
			output: `{"firstName":"John","lastName":"Doe","age":21}`,
		},
		{
			name: "schema no match",
			fields: fields{
				schema: schemaDef,
				part:   0,
			},
			arg: [][]byte{
				[]byte(`{"firstName":"John","lastName":"Doe","age":-20}`),
			},
			output: `{"firstName":"John","lastName":"Doe","age":-20}`,
			err:    `age must be greater than or equal to 0`,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			conf, err := testutil.ProcessorFromYAML(fmt.Sprintf(`
json_schema:
  schema: |
    %v
`, strings.ReplaceAll(tt.fields.schema, "\n", " ")))
			require.NoError(t, err)

			c, err := mock.NewManager().NewProcessor(conf)
			if err != nil {
				t.Error(err)
				return
			}
			msgs, _ := c.ProcessBatch(context.Background(), message.QuickBatch(tt.arg))

			if len(msgs) != 1 {
				t.Fatalf("Test '%v' did not succeed", tt.name)
			}

			if exp, act := tt.output, string(message.GetAllBytes(msgs[0])[0]); exp != act {
				t.Errorf("Wrong result '%v': %v != %v", tt.name, act, exp)
			}
			_ = msgs[0].Iter(func(i int, part *message.Part) error {
				act := part.ErrorGet()
				if act != nil && act.Error() != tt.err {
					t.Errorf("Wrong error message '%v': %v != %v", tt.name, act, tt.err)
				}
				return nil
			})
		})
	}
}

func TestJSONSchemaLowercaseDescriptionCheck(t *testing.T) {
	schema := `{
  "$id": "https://example.com/person.schema.json",
  "$schema": "http://json-schema.org/draft-07/schema#",
  "title": "Person",
  "type": "object",
  "properties": {
    "firstName": {
      "type": "string",
      "description": "The person's first name."
    },
    "addresses": {
      "description": "The person's addresses.'",
      "type": "array",
      "items": {
        "type": "object",
        "properties": {
          "cityName": {
            "description": "The city's name'",
            "type": "string",
            "maxLength": 50
          },
          "postCode": {
            "description": "The city's postal code'",
            "type": "string",
            "maxLength": 50
          }
        },
        "required": [
          "cityName"
        ]
      }
    }
  }
}`

	type fields struct {
		schema string
		part   int
	}
	tests := []struct {
		name   string
		fields fields
		arg    [][]byte
		output string
		err    string
	}{
		{
			name: "schema match",
			fields: fields{
				schema: schema,
				part:   0,
			},
			arg: [][]byte{
				[]byte(`{"firstName":"John","addresses":[{"cityName":"Reading", "postCode":"RG1"},{"cityName":"London", "postCode":"E1"}]}`),
			},
			output: `{"firstName":"John","addresses":[{"cityName":"Reading", "postCode":"RG1"},{"cityName":"London", "postCode":"E1"}]}`,
		},
		{
			name: "schema no match",
			fields: fields{
				schema: schema,
				part:   0,
			},
			arg: [][]byte{
				[]byte(`{"firstName":"John","addresses":[{"postCode":"RG1"},{"cityName":"London", "postCode":"E1"}]}`),
			},
			output: `{"firstName":"John","addresses":[{"postCode":"RG1"},{"cityName":"London", "postCode":"E1"}]}`,
			err:    `addresses.0 cityName is required`,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			conf, err := testutil.ProcessorFromYAML(fmt.Sprintf(`
json_schema:
  schema: |
    %v
`, strings.ReplaceAll(tt.fields.schema, "\n", " ")))
			require.NoError(t, err)

			c, err := mock.NewManager().NewProcessor(conf)
			if err != nil {
				t.Error(err)
				return
			}
			msgs, _ := c.ProcessBatch(context.Background(), message.QuickBatch(tt.arg))

			if len(msgs) != 1 {
				t.Fatalf("Test '%v' did not succeed", tt.name)
			}

			if exp, act := tt.output, string(message.GetAllBytes(msgs[0])[0]); exp != act {
				t.Errorf("Wrong result '%v': %v != %v", tt.name, act, exp)
			}
			_ = msgs[0].Iter(func(i int, part *message.Part) error {
				act := part.ErrorGet()
				if act != nil && act.Error() != tt.err {
					t.Errorf("Wrong error message '%v': %v != %v", tt.name, act, tt.err)
				}
				return nil
			})
		})
	}
}

func TestJSONSchemaExternalSchemaHTTPS(t *testing.T) {
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte(`{"type":"integer"}`))
	}))
	t.Cleanup(srv.Close)

	// gojsonschema fetches remote schemas with http.Get, which uses
	// http.DefaultTransport, so trust the test server's certificate there.
	originalTransport := http.DefaultTransport
	http.DefaultTransport = srv.Client().Transport
	t.Cleanup(func() { http.DefaultTransport = originalTransport })

	conf, err := testutil.ProcessorFromYAML(fmt.Sprintf(`
json_schema:
  schema_path: %s/schema.json
`, srv.URL))
	require.NoError(t, err)

	proc, err := mock.NewManager().NewProcessor(conf)
	require.NoError(t, err)

	msgs, res := proc.ProcessBatch(context.Background(), message.QuickBatch([][]byte{
		[]byte(`42`),
		[]byte(`"not an integer"`),
	}))
	require.NoError(t, res)
	require.Len(t, msgs, 1)
	require.Len(t, msgs[0], 2)

	assert.NoError(t, msgs[0][0].ErrorGet())
	assert.EqualError(t, msgs[0][1].ErrorGet(), "(root) invalid type. expected: integer, given: string")
}

func TestJSONSchemaSchemaPathInvalidReference(t *testing.T) {
	tests := []struct {
		path    string
		wantErr string
	}{
		{path: "./schema.json", wantErr: "must be canonical"},
		{path: "/tmp/schema.json", wantErr: "must be canonical"},
		{path: "ftp://example.com/schema.json", wantErr: `unsupported protocol scheme "ftp"`},
	}

	for _, tt := range tests {
		t.Run(tt.path, func(t *testing.T) {
			conf, err := testutil.ProcessorFromYAML(fmt.Sprintf(`
json_schema:
  schema_path: %q
`, tt.path))
			require.NoError(t, err)

			_, err = mock.NewManager().NewProcessor(conf)
			require.Error(t, err)
			assert.Contains(t, err.Error(), tt.wantErr)
		})
	}
}

func TestJSONSchemaPathNotExist(t *testing.T) {
	conf, err := testutil.ProcessorFromYAML(`
json_schema:
  schema_path: file://path_does_not_exist
`)
	require.NoError(t, err)

	_, err = mock.NewManager().NewProcessor(conf)
	if err == nil {
		t.Error("expected error from loading non existent schema file")
	}
}

func TestJSONSchemaInvalidSchema(t *testing.T) {
	schema := `{
		"$schema": "http://json-schema.org/draft-07/schema#",
		"type": "any"
	}`

	tmpSchemaFile, err := os.CreateTemp("", "bento_jsonschema_invalid_schema_test")
	if err != nil {
		t.Fatal(err)
	}
	defer os.Remove(tmpSchemaFile.Name())

	// write schema definition to tmpfile
	if _, err := tmpSchemaFile.WriteString(schema); err != nil {
		t.Fatal(err)
	}

	conf, err := testutil.ProcessorFromYAML(`
json_schema:
  schema_path: ` + fmt.Sprintf("file://%s", tmpSchemaFile.Name()) + `
`)
	require.NoError(t, err)

	_, err = mock.NewManager().NewProcessor(conf)
	if err == nil {
		t.Error("expected error from loading bad schema")
	}
}
