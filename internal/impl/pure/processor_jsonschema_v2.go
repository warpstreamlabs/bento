package pure

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"github.com/warpstreamlabs/bento/internal/jsonschema"
	"github.com/warpstreamlabs/bento/public/service"
)

const (
	jschemaV2PFieldSchemaPath = "schema_path"
	jschemaV2PFieldSchema     = "schema"
)

func jschemaV2ProcSpec() *service.ConfigSpec {
	return service.NewConfigSpec().
		Categories("Mapping").
		Version("1.24.0").
		Summary(`Checks messages against a provided JSON Schema definition but does not change the payload under any circumstances. If a message does not match the schema it can be caught using error handling methods outlined [here](/docs/configuration/error_handling).`).
		Description(`
This processor supports JSON Schema drafts 4, 6, 7, 2019-09 and 2020-12, selected by the `+"`$schema`"+` keyword of the schema. A schema without `+"`$schema`"+` is read as draft-07.

It differs from the `+"[`json_schema`](/docs/components/processors/json_schema)"+` processor in the following ways:

- Schemas declaring draft 2019-09 or 2020-12 are validated with those drafts. The `+"`json_schema`"+` processor loads them but skips keywords they introduced, such as `+"`prefixItems` and `unevaluatedProperties`"+`, does not resolve a reference to an `+"`$anchor`"+`, and ignores keywords next to a `+"`$ref`"+`.
- A schema without `+"`$schema`"+` must be valid draft-07. The `+"`json_schema`"+` processor accepts keywords from drafts 4, 6 and 7 side by side in such a schema, for example the boolean `+"`exclusiveMinimum`"+` of draft-04, and this processor rejects it when it starts.
- Validation errors are worded differently, so a config that matches on the error text needs updating when it moves to this processor.
- Fetching a schema or a reference over HTTP times out after 30 seconds.

Please refer to the [JSON Schema website](https://json-schema.org/) for information and tutorials regarding the syntax of the schema.`).
		Footnotes(`
## Examples

With the following JSON Schema document:

`+"```json"+`
{
	"$id": "https://example.com/person.schema.json",
	"$schema": "https://json-schema.org/draft/2020-12/schema",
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
	},
	"unevaluatedProperties": false
}
`+"```"+`

And the following Bento configuration:

`+"```yaml"+`
pipeline:
  processors:
  - json_schema_v2:
      schema_path: "file:///path/to/schema.json"
  - catch:
    - log:
        level: ERROR
        message: "Schema validation failed due to: ${!error()}"
    - mapping: 'root = deleted()' # Drop messages that fail
`+"```"+`

If a payload being processed looked like:

`+"```json"+`
{"firstName":"John","lastName":"Doe","age":-21}
`+"```"+`

Then a log message would appear explaining the fault and the payload would be
dropped.`).
		Fields(
			service.NewStringField(jschemaV2PFieldSchema).
				Description("A schema to apply. Use either this or the `schema_path` field.").
				Optional(),
			service.NewStringField(jschemaV2PFieldSchemaPath).
				Description("The path of a schema document to apply, as a `file://`, `http://` or `https://` URL. Use either this or the `schema` field. A relative `$ref` inside the document is resolved against this URL, which for a file requires an absolute path such as `file:///etc/schemas/person.json`.").
				Optional(),
		)
}

func init() {
	err := service.RegisterProcessor(
		"json_schema_v2", jschemaV2ProcSpec(),
		func(conf *service.ParsedConfig, res *service.Resources) (service.Processor, error) {
			schemaStr, _ := conf.FieldString(jschemaV2PFieldSchema)
			schemaPath, _ := conf.FieldString(jschemaV2PFieldSchemaPath)
			return newJSONSchemaV2(schemaStr, schemaPath, res)
		})
	if err != nil {
		panic(err)
	}
}

type jsonSchemaV2Proc struct {
	log    *service.Logger
	schema *jsonschema.Schema
}

func newJSONSchemaV2(schemaStr, schemaPath string, res *service.Resources) (*jsonSchemaV2Proc, error) {
	var schema *jsonschema.Schema
	var err error

	switch {
	case schemaPath != "":
		if !strings.HasPrefix(schemaPath, "file://") &&
			!strings.HasPrefix(schemaPath, "http://") &&
			!strings.HasPrefix(schemaPath, "https://") {
			return nil, errors.New("invalid schema_path provided, must start with file://, http:// or https://")
		}
		schema, err = jsonschema.CompilePath(schemaPath, res.FS())
	case schemaStr != "":
		schema, err = jsonschema.CompileString(schemaStr, res.FS())
	default:
		return nil, errors.New("either schema or schema_path must be provided")
	}
	if err != nil {
		return nil, fmt.Errorf("failed to load JSON schema definition: %w", err)
	}

	return &jsonSchemaV2Proc{
		log:    res.Logger(),
		schema: schema,
	}, nil
}

func (s *jsonSchemaV2Proc) Process(_ context.Context, msg *service.Message) (service.MessageBatch, error) {
	doc, err := msg.AsStructured()
	if err != nil {
		s.log.Debugf("Failed to parse part into json: %v", err)
		return nil, err
	}

	if err := jsonschema.Validate(s.schema, doc); err != nil {
		s.log.Debugf("The document is not valid: %v", err)
		return nil, err
	}

	return service.MessageBatch{msg}, nil
}

func (s *jsonSchemaV2Proc) Close(context.Context) error {
	return nil
}
