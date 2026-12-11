// Package jsonschema wraps the JSON Schema implementation behind the
// json_schema_v2 processor: schema compilation, instance normalisation and
// error rendering.
package jsonschema

import (
	"bytes"
	"encoding/json"
	"errors"
	"io/fs"
	"net/http"
	"net/url"
	"path/filepath"
	"runtime"
	"strings"
	"time"

	"github.com/santhosh-tekuri/jsonschema/v6"
)

// Schema is a compiled JSON Schema definition.
type Schema = jsonschema.Schema

// inlineURL names schemas supplied literally in a config rather than loaded
// from a path. It serves as the base for relative references and is stripped
// from validation errors so it never reaches users.
const inlineURL = "inline://schema.json"

// remoteTimeout bounds fetching a schema over HTTP.
const remoteTimeout = time.Second * 30

// newCompiler returns a compiler that reads files through the provided
// filesystem and fetches http(s) locations with a bounded timeout. References
// with any other scheme fail to compile.
func newCompiler(f fs.FS) *jsonschema.Compiler {
	remote := &httpLoader{client: &http.Client{Timeout: remoteTimeout}}

	c := jsonschema.NewCompiler()
	c.UseLoader(jsonschema.SchemeURLLoader{
		"file":  fileLoader{fs: f},
		"http":  remote,
		"https": remote,
	})

	// A schema without `$schema` is read as draft-07, the newest draft the
	// json_schema processor enforces, so the same undeclared schema gives the
	// same verdicts in both. Pinned here so a library upgrade cannot move it.
	c.DefaultDraft(jsonschema.Draft7)

	// Drafts 2019-09 and later treat `format` as an annotation unless asserted,
	// whereas the json_schema processor asserts it for every draft.
	c.AssertFormat()

	return c
}

// CompileString compiles a schema supplied inline. An inline schema has no
// location to resolve relative references against, but absolute ones are
// resolved on the same terms as CompilePath so that both config fields of a
// component behave alike.
func CompileString(schema string, f fs.FS) (*Schema, error) {
	doc, err := jsonschema.UnmarshalJSON(strings.NewReader(schema))
	if err != nil {
		return nil, err
	}

	c := newCompiler(f)
	if err := c.AddResource(inlineURL, doc); err != nil {
		return nil, err
	}
	s, err := c.Compile(inlineURL)
	if err != nil {
		return nil, errors.New(strings.ReplaceAll(err.Error(), inlineURL+"#", "schema"))
	}
	return s, nil
}

// CompilePath compiles a schema from a file:// or http(s):// location.
func CompilePath(path string, f fs.FS) (*Schema, error) {
	return newCompiler(f).Compile(path)
}

// Normalise converts a value into the types the validator accepts by
// round-tripping it through encoding/json, which renders []byte as base64 and
// time.Time as RFC3339. Both are reachable as structured message values, and
// the validator rejects them outright otherwise.
func Normalise(v any) (any, error) {
	b, err := json.Marshal(v)
	if err != nil {
		return nil, err
	}
	return jsonschema.UnmarshalJSON(bytes.NewReader(b))
}

// Validate checks a value against a schema, normalising it first.
func Validate(s *Schema, v any) error {
	doc, err := Normalise(v)
	if err != nil {
		return err
	}
	return FormatError(s.Validate(doc))
}

// FormatError rewrites a validation failure for display. The first line of the
// underlying message names the schema resource, which for inline schemas is a
// synthetic URL, so it is dropped and the tree of causes beneath it kept.
func FormatError(err error) error {
	var verr *jsonschema.ValidationError
	if !errors.As(err, &verr) {
		return err
	}

	lines := strings.Split(verr.Error(), "\n")
	if len(lines) < 2 {
		return err
	}
	return errors.New(strings.Join(lines[1:], "\n"))
}

// fileLoader resolves file:// URLs through a Bento filesystem.
type fileLoader struct {
	fs fs.FS
}

func (l fileLoader) Load(rawURL string) (any, error) {
	// The prefix is trimmed rather than the URL parsed, as the json_schema
	// processor does: in a relative location such as file://../schema.json a
	// parser reads `..` as the host and loses it.
	path := strings.TrimPrefix(rawURL, "file://")

	path, err := url.PathUnescape(path)
	if err != nil {
		return nil, err
	}

	if runtime.GOOS == "windows" {
		path = strings.TrimPrefix(path, "/")
		path = filepath.FromSlash(path)
	}

	file, err := l.fs.Open(path)
	if err != nil {
		return nil, err
	}
	defer file.Close()

	return jsonschema.UnmarshalJSON(file)
}

// httpLoader resolves http(s):// URLs with a bounded timeout.
type httpLoader struct {
	client *http.Client
}

func (l *httpLoader) Load(rawURL string) (any, error) {
	resp, err := l.client.Get(rawURL)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()

	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return nil, errors.New("failed to fetch schema: " + resp.Status)
	}
	return jsonschema.UnmarshalJSON(resp.Body)
}
