package docs_test

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"gopkg.in/yaml.v3"

	"github.com/warpstreamlabs/bento/internal/docs"
)

func containsTestSpecs() docs.FieldSpecs {
	return docs.FieldSpecs{
		docs.FieldObject("aws", "").WithChildren(
			docs.FieldBool("enabled", "").HasDefault(false),
			docs.FieldString("region", "").HasDefault(""),
		),
		docs.FieldString("name", "").HasDefault("x"),
	}
}

func parseContainsConf(t *testing.T, conf string) *docs.ParsedConfig {
	t.Helper()
	return parseContainsConfWithSpecs(t, containsTestSpecs(), conf)
}

func parseContainsConfWithSpecs(t *testing.T, specs docs.FieldSpecs, conf string) *docs.ParsedConfig {
	t.Helper()
	var node yaml.Node
	require.NoError(t, yaml.Unmarshal([]byte(conf), &node))
	pConf, err := specs.ParsedConfigFromAny(node.Content[0])
	require.NoError(t, err)
	return pConf
}

func containsContainerSpecs() docs.FieldSpecs {
	return docs.FieldSpecs{
		docs.FieldObject("items", "").Array().WithChildren(
			docs.FieldString("name", "").HasDefault("x"),
			docs.FieldBool("enabled", "").HasDefault(false),
		),
		docs.FieldObject("grid", "").ArrayOfArrays().WithChildren(
			docs.FieldString("name", "").HasDefault("x"),
		),
		docs.FieldObject("mapping", "").Map().WithChildren(
			docs.FieldString("name", "").HasDefault("x"),
			docs.FieldBool("enabled", "").HasDefault(false),
		),
	}
}

func TestParsedConfigContainsObjectListChildren(t *testing.T) {
	pConf := parseContainsConfWithSpecs(t, containsContainerSpecs(), "items:\n  - name: first\n")

	children, err := pConf.FieldObjectList("items")
	require.NoError(t, err)
	require.Len(t, children, 1)

	assert.True(t, children[0].Contains("name"))
	assert.False(t, children[0].Contains("enabled"), "enabled was only added as a default")
}

func TestParsedConfigContainsObjectListOfListsChildren(t *testing.T) {
	pConf := parseContainsConfWithSpecs(t, containsContainerSpecs(), "grid:\n  - - {}\n")

	lists, err := pConf.FieldObjectListOfLists("grid")
	require.NoError(t, err)
	require.Len(t, lists, 1)
	require.Len(t, lists[0], 1)

	assert.False(t, lists[0][0].Contains("name"), "name was only added as a default")
}

func TestParsedConfigContainsObjectMapChildren(t *testing.T) {
	pConf := parseContainsConfWithSpecs(t, containsContainerSpecs(), "mapping:\n  key1:\n    enabled: true\n")

	mapping, err := pConf.FieldObjectMap("mapping")
	require.NoError(t, err)
	require.Contains(t, mapping, "key1")

	assert.True(t, mapping["key1"].Contains("enabled"))
	assert.False(t, mapping["key1"].Contains("name"), "name was only added as a default")
}

func TestParsedConfigContainsObjectListChildrenFromAny(t *testing.T) {
	pConf, err := containsContainerSpecs().ParsedConfigFromAny(map[string]any{
		"items": []any{map[string]any{"enabled": true}},
	})
	require.NoError(t, err)

	children, err := pConf.FieldObjectList("items")
	require.NoError(t, err)
	require.Len(t, children, 1)

	assert.True(t, children[0].Contains("enabled"))
	assert.False(t, children[0].Contains("name"), "name was only added as a default")
}

func TestParsedConfigContainsUnsetFields(t *testing.T) {
	pConf := parseContainsConf(t, "name: hello\n")

	// Default values are still accessible via Field.
	v, exists := pConf.Field("aws", "enabled")
	require.True(t, exists)
	assert.Equal(t, false, v)

	assert.True(t, pConf.Contains("name"))
	assert.False(t, pConf.Contains("aws"), "aws was not set in the config")
	assert.False(t, pConf.Contains("aws", "enabled"))
	assert.False(t, pConf.Namespace("aws").Contains("enabled"))
}

func TestParsedConfigContainsSetFields(t *testing.T) {
	pConf := parseContainsConf(t, "aws:\n  region: eu-west-1\n")

	assert.True(t, pConf.Contains("aws"))
	assert.True(t, pConf.Contains("aws", "region"))
	assert.True(t, pConf.Namespace("aws").Contains("region"))
	assert.False(t, pConf.Contains("aws", "enabled"), "enabled was only added as a default")
	assert.False(t, pConf.Contains("name"), "name was only added as a default")
}

func TestParsedConfigContainsFromAny(t *testing.T) {
	pConf, err := containsTestSpecs().ParsedConfigFromAny(map[string]any{
		"aws": map[string]any{"enabled": true},
	})
	require.NoError(t, err)

	assert.True(t, pConf.Contains("aws"))
	assert.True(t, pConf.Contains("aws", "enabled"))
	assert.False(t, pConf.Contains("aws", "region"))
	assert.False(t, pConf.Contains("name"))
}
