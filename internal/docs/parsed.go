package docs

import (
	"fmt"
	"strings"
	"time"

	"github.com/Jeffail/gabs/v2"
	"gopkg.in/yaml.v3"

	"github.com/warpstreamlabs/bento/internal/value"
)

func (f FieldSpec) ParsedConfigFromAny(v any) (pConf *ParsedConfig, err error) {
	pConf = &ParsedConfig{}
	switch t := v.(type) {
	case *yaml.Node:
		pConf.line = &t.Line
		pConf.generic, err = f.YAMLToValue(t, ToValueConfig{})
		if err == nil && len(f.Children) > 0 {
			pConf.provided = providedForFieldYAML(f, t)
		}
	default:
		// The provided fields are recorded before parsing, as parsing adds
		// default values to the source map.
		if len(f.Children) > 0 {
			pConf.provided = providedForFieldAny(f, v)
		}
		pConf.generic, err = f.AnyToValue(v, ToValueConfig{})
		if err != nil {
			pConf.provided = nil
		}
	}
	return
}

func (f FieldSpecs) ParsedConfigFromAny(v any) (pConf *ParsedConfig, err error) {
	pConf = &ParsedConfig{}
	switch t := v.(type) {
	case *yaml.Node:
		pConf.line = &t.Line
		pConf.generic, err = f.YAMLToMap(t, ToValueConfig{})
		if err == nil {
			pConf.provided = providedFromYAML(f, t)
		}
	default:
		// The provided fields are recorded before parsing, as parsing adds
		// default values to the source map.
		if m, ok := v.(map[string]any); ok {
			pConf.provided = providedFromAny(f, m)
		}
		pConf.generic, err = f.AnyToMap(v, ToValueConfig{})
		if err != nil {
			pConf.provided = nil
		}
	}
	return
}

// providedFromYAML builds a map mirroring the fields that were explicitly
// present in a YAML mapping node, recursing into object fields so that
// nested fields are only marked as provided when they were also set
// explicitly. Values are existence markers only; default values that were
// added during parsing are not included.
func providedFromYAML(f FieldSpecs, node *yaml.Node) map[string]any {
	node = unwrapDocumentNode(node)
	provided := map[string]any{}
	if node == nil || node.Kind != yaml.MappingNode {
		return provided
	}

	specsMap := map[string]FieldSpec{}
	for _, field := range f {
		specsMap[field.Name] = field
	}

	for _, pair := range resolveMergeKeys(node) {
		fieldName := pair.key.Value
		if _, exists := provided[fieldName]; exists {
			continue
		}
		if spec, exists := specsMap[fieldName]; exists {
			provided[fieldName] = providedForFieldYAML(spec, pair.value)
		} else {
			provided[fieldName] = struct{}{}
		}
	}
	return provided
}

// providedForFieldYAML builds the provided-fields mirror for a single field
// value. Fields with children are mirrored by recursing into those children
// wherever the field kind carries them: the value itself for objects, each
// element for arrays and arrays of arrays, and each value for maps. Anything
// else is an existence marker.
func providedForFieldYAML(spec FieldSpec, node *yaml.Node) any {
	if len(spec.Children) == 0 || node == nil {
		return struct{}{}
	}
	switch spec.Kind {
	case KindArray:
		if node.Kind != yaml.SequenceNode {
			return struct{}{}
		}
		items := make([]any, len(node.Content))
		for i, item := range node.Content {
			if item.Kind == yaml.MappingNode {
				items[i] = providedFromYAML(spec.Children, item)
			} else {
				items[i] = struct{}{}
			}
		}
		return items
	case Kind2DArray:
		if node.Kind != yaml.SequenceNode {
			return struct{}{}
		}
		outer := make([]any, len(node.Content))
		for i, inner := range node.Content {
			if inner.Kind != yaml.SequenceNode {
				outer[i] = struct{}{}
				continue
			}
			items := make([]any, len(inner.Content))
			for j, item := range inner.Content {
				if item.Kind == yaml.MappingNode {
					items[j] = providedFromYAML(spec.Children, item)
				} else {
					items[j] = struct{}{}
				}
			}
			outer[i] = items
		}
		return outer
	case KindMap:
		if node.Kind != yaml.MappingNode {
			return struct{}{}
		}
		values := map[string]any{}
		for _, pair := range resolveMergeKeys(node) {
			if pair.value.Kind == yaml.MappingNode {
				values[pair.key.Value] = providedFromYAML(spec.Children, pair.value)
			} else {
				values[pair.key.Value] = struct{}{}
			}
		}
		return values
	default:
		if spec.Type == FieldTypeObject && node.Kind == yaml.MappingNode {
			return providedFromYAML(spec.Children, node)
		}
		return struct{}{}
	}
}

// providedFromAny builds a map mirroring the fields that were explicitly
// present in a generic map value, following the same rules as
// providedFromYAML.
func providedFromAny(f FieldSpecs, m map[string]any) map[string]any {
	provided := map[string]any{}

	specsMap := map[string]FieldSpec{}
	for _, field := range f {
		specsMap[field.Name] = field
	}

	for fieldName, fieldValue := range m {
		if spec, exists := specsMap[fieldName]; exists {
			provided[fieldName] = providedForFieldAny(spec, fieldValue)
		} else {
			provided[fieldName] = struct{}{}
		}
	}
	return provided
}

// providedForFieldAny builds the provided-fields mirror for a single field
// value, following the same rules as providedForFieldYAML.
func providedForFieldAny(spec FieldSpec, v any) any {
	if len(spec.Children) == 0 {
		return struct{}{}
	}
	switch spec.Kind {
	case KindArray:
		list, ok := v.([]any)
		if !ok {
			return struct{}{}
		}
		items := make([]any, len(list))
		for i, item := range list {
			if childMap, ok := item.(map[string]any); ok {
				items[i] = providedFromAny(spec.Children, childMap)
			} else {
				items[i] = struct{}{}
			}
		}
		return items
	case Kind2DArray:
		list, ok := v.([]any)
		if !ok {
			return struct{}{}
		}
		outer := make([]any, len(list))
		for i, inner := range list {
			innerList, ok := inner.([]any)
			if !ok {
				outer[i] = struct{}{}
				continue
			}
			items := make([]any, len(innerList))
			for j, item := range innerList {
				if childMap, ok := item.(map[string]any); ok {
					items[j] = providedFromAny(spec.Children, childMap)
				} else {
					items[j] = struct{}{}
				}
			}
			outer[i] = items
		}
		return outer
	case KindMap:
		valueMap, ok := v.(map[string]any)
		if !ok {
			return struct{}{}
		}
		values := map[string]any{}
		for key, val := range valueMap {
			if childMap, ok := val.(map[string]any); ok {
				values[key] = providedFromAny(spec.Children, childMap)
			} else {
				values[key] = struct{}{}
			}
		}
		return values
	default:
		if spec.Type == FieldTypeObject {
			if childMap, ok := v.(map[string]any); ok {
				return providedFromAny(spec.Children, childMap)
			}
		}
		return struct{}{}
	}
}

// ParsedConfig represents a plugin configuration that has been validated and
// parsed from a ConfigSpec, and allows plugin constructors to access
// configuration fields.
type ParsedConfig struct {
	hiddenPath []string
	generic    any
	// provided mirrors the structure of generic but only contains fields
	// that were explicitly set in the source config, without any default
	// values added during parsing. It is nil for parsed configs that were
	// constructed programmatically rather than from a source config.
	provided any
	line     *int
}

func (p *ParsedConfig) Raw() any {
	return p.generic
}

func (p *ParsedConfig) Line() (int, bool) {
	if p.line == nil {
		return 0, false
	}
	return *p.line, true
}

// Namespace returns a version of the parsed config at a given field namespace.
// This is useful for extracting multiple fields under the same grouping.
func (p *ParsedConfig) Namespace(path ...string) *ParsedConfig {
	tmpConfig := *p
	tmpConfig.hiddenPath = append([]string{}, p.hiddenPath...)
	tmpConfig.hiddenPath = append(tmpConfig.hiddenPath, path...)
	return &tmpConfig
}

// Field accesses a Field from the parsed config by its name and returns the
// value if the Field is found and a boolean indicating whether it was found.
// Nested fields can be accessed by specifying the series of Field names.
func (p *ParsedConfig) Field(path ...string) (any, bool) {
	gObj := gabs.Wrap(p.generic).S(p.hiddenPath...)
	if exists := gObj.Exists(path...); !exists {
		return nil, false
	}
	return gObj.S(path...).Data(), true
}

func (p *ParsedConfig) FullDotPath(path ...string) string {
	var fullPath []string
	fullPath = append(fullPath, p.hiddenPath...)
	fullPath = append(fullPath, path...)
	return strings.Join(fullPath, ".")
}

// Contains checks whether the parsed config contains a given field identified
// by its name. A field that was not set in the source config is not
// considered to be contained, even when a default value was added for it
// during parsing.
func (p *ParsedConfig) Contains(path ...string) bool {
	if p.provided != nil {
		gObj := gabs.Wrap(p.provided).S(p.hiddenPath...)
		if gObj == nil {
			return false
		}
		return gObj.Exists(path...)
	}
	gObj := gabs.Wrap(p.generic).S(p.hiddenPath...)
	return gObj.Exists(path...)
}

// providedAt returns the provided-fields value at a path within the parsed
// config, following the same hidden path rules as Field. The second return
// value is false when no provided-fields record exists for the path, in which
// case child configs keep the Contains fallback behaviour.
func (p *ParsedConfig) providedAt(path ...string) (any, bool) {
	if p.provided == nil {
		return nil, false
	}
	gObj := gabs.Wrap(p.provided).S(p.hiddenPath...)
	if gObj == nil || !gObj.Exists(path...) {
		return nil, false
	}
	return gObj.S(path...).Data(), true
}

// FieldAny accesses a field from the parsed config by its name that can assume
// any value type. If the field is not found an error is returned.
func (p *ParsedConfig) FieldAny(path ...string) (any, error) {
	v, exists := p.Field(path...)
	if !exists {
		return nil, fmt.Errorf("field '%v' was not found in the config", p.FullDotPath(path...))
	}
	return v, nil
}

// FieldAnyList accesses a field that is a list of any value types from the
// parsed config by its name and returns the value as an array of *ParsedConfig
// types, where each one represents an object or value in the list. Returns an
// error if the field is not found, or is not a list of values.
func (p *ParsedConfig) FieldAnyList(path ...string) ([]*ParsedConfig, error) {
	v, exists := p.Field(path...)
	if !exists {
		return nil, fmt.Errorf("field '%v' was not found in the config", p.FullDotPath(path...))
	}
	iList, ok := v.([]any)
	if !ok {
		return nil, fmt.Errorf("expected field '%v' to be a list, got %T", p.FullDotPath(path...), v)
	}
	var pList []any
	if pv, ok := p.providedAt(path...); ok {
		pList, _ = pv.([]any)
	}
	sList := make([]*ParsedConfig, len(iList))
	for i, ev := range iList {
		child := &ParsedConfig{
			generic: ev,
		}
		if i < len(pList) {
			child.provided = pList[i]
		}
		sList[i] = child
	}
	return sList, nil
}

// FieldAnyMap accesses a field that is an object of arbitrary keys and any
// values from the parsed config by its name and returns a map of *ParsedConfig
// types, where each one represents an object or value in the map. Returns an
// error if the field is not found, or is not an object.
func (p *ParsedConfig) FieldAnyMap(path ...string) (map[string]*ParsedConfig, error) {
	v, exists := p.Field(path...)
	if !exists {
		return nil, fmt.Errorf("field '%v' was not found in the config", p.FullDotPath(path...))
	}
	iMap, ok := v.(map[string]any)
	if !ok {
		return nil, fmt.Errorf("expected field '%v' to be a string map, got %T", p.FullDotPath(path...), v)
	}
	var pMap map[string]any
	if pv, ok := p.providedAt(path...); ok {
		pMap, _ = pv.(map[string]any)
	}
	sMap := make(map[string]*ParsedConfig, len(iMap))
	for k, v := range iMap {
		child := &ParsedConfig{
			generic: v,
		}
		if pv, ok := pMap[k]; ok {
			child.provided = pv
		}
		sMap[k] = child
	}
	return sMap, nil
}

// FieldString accesses a string field from the parsed config by its name. If
// the field is not found or is not a string an error is returned.
func (p *ParsedConfig) FieldString(path ...string) (string, error) {
	v, exists := p.Field(path...)
	if !exists {
		return "", fmt.Errorf("field '%v' was not found in the config", p.FullDotPath(path...))
	}
	str, ok := v.(string)
	if !ok {
		return "", fmt.Errorf("expected field '%v' to be a string, got %T", p.FullDotPath(path...), v)
	}
	return str, nil
}

// FieldDuration accesses a duration string field from the parsed config by its
// name. If the field is not found or is not a valid duration string an error is
// returned.
func (p *ParsedConfig) FieldDuration(path ...string) (time.Duration, error) {
	v, exists := p.Field(path...)
	if !exists {
		return 0, fmt.Errorf("field '%v' was not found in the config", p.FullDotPath(path...))
	}
	str, ok := v.(string)
	if !ok {
		return 0, fmt.Errorf("expected field '%v' to be a string, got %T", p.FullDotPath(path...), v)
	}
	d, err := time.ParseDuration(str)
	if err != nil {
		return 0, fmt.Errorf("failed to parse '%v' as a duration string: %w", p.FullDotPath(path...), err)
	}
	return d, nil
}

// FieldStringList accesses a field that is a list of strings from the parsed
// config by its name and returns the value. Returns an error if the field is
// not found, or is not a list of strings.
func (p *ParsedConfig) FieldStringList(path ...string) ([]string, error) {
	v, exists := p.Field(path...)
	if !exists {
		return nil, fmt.Errorf("field '%v' was not found in the config", p.FullDotPath(path...))
	}
	iList, ok := v.([]any)
	if !ok {
		if sList, ok := v.([]string); ok {
			return sList, nil
		}
		return nil, fmt.Errorf("expected field '%v' to be a string list, got %T", p.FullDotPath(path...), v)
	}
	sList := make([]string, len(iList))
	for i, ev := range iList {
		if sList[i], ok = ev.(string); !ok {
			return nil, fmt.Errorf("expected field '%v' to be a string list, found an element of type %T", p.FullDotPath(path...), ev)
		}
	}
	return sList, nil
}

// FieldStringListOfLists accesses a field that is a list of lists of strings
// from the parsed config by its name and returns the value. Returns an error if
// the field is not found, or is not a list of lists of strings.
func (p *ParsedConfig) FieldStringListOfLists(path ...string) ([][]string, error) {
	v, exists := p.Field(path...)
	if !exists {
		return nil, fmt.Errorf("field '%v' was not found in the config", p.FullDotPath(path...))
	}
	iList, ok := v.([]any)
	if !ok {
		if sList, ok := v.([][]string); ok {
			return sList, nil
		}
		return nil, fmt.Errorf("expected field '%v' to be a list of string lists, got %T", p.FullDotPath(path...), v)
	}
	sList := make([][]string, len(iList))
	for i, ev := range iList {
		switch t := ev.(type) {
		case []string:
			sList[i] = t
		case []any:
			tmpList := make([]string, len(t))
			for j, evv := range t {
				if tmpList[j], ok = evv.(string); !ok {
					return nil, fmt.Errorf("expected field '%v' to be a string list, found an element of type %T", p.FullDotPath(path...), evv)
				}
			}
			sList[i] = tmpList
		}
	}
	return sList, nil
}

// FieldStringMap accesses a field that is an object of arbitrary keys and
// string values from the parsed config by its name and returns the value.
// Returns an error if the field is not found, or is not an object of strings.
func (p *ParsedConfig) FieldStringMap(path ...string) (map[string]string, error) {
	v, exists := p.Field(path...)
	if !exists {
		return nil, fmt.Errorf("field '%v' was not found in the config", p.FullDotPath(path...))
	}
	iMap, ok := v.(map[string]any)
	if !ok {
		if sMap, ok := v.(map[string]string); ok {
			return sMap, nil
		}
		return nil, fmt.Errorf("expected field '%v' to be a string map, got %T", p.FullDotPath(path...), v)
	}
	sMap := make(map[string]string, len(iMap))
	for k, ev := range iMap {
		if sMap[k], ok = ev.(string); !ok {
			return nil, fmt.Errorf("expected field '%v' to be a string map, found an element of type %T", p.FullDotPath(path...), ev)
		}
	}
	return sMap, nil
}

// FieldInt accesses an int field from the parsed config by its name and returns
// the value. Returns an error if the field is not found or is not an int.
func (p *ParsedConfig) FieldInt(path ...string) (int, error) {
	v, exists := p.Field(path...)
	if !exists {
		return 0, fmt.Errorf("field '%v' was not found in the config", p.FullDotPath(path...))
	}
	i, err := value.IGetInt(v)
	if err != nil {
		return 0, fmt.Errorf("expected field '%v' to be an int, got %T", p.FullDotPath(path...), v)
	}
	return int(i), nil
}

// FieldIntList accesses a field that is a list of integers from the parsed
// config by its name and returns the value. Returns an error if the field is
// not found, or is not a list of integers.
func (p *ParsedConfig) FieldIntList(path ...string) ([]int, error) {
	v, exists := p.Field(path...)
	if !exists {
		return nil, fmt.Errorf("field '%v' was not found in the config", p.FullDotPath(path...))
	}
	iList, ok := v.([]any)
	if !ok {
		if sList, ok := v.([]int); ok {
			return sList, nil
		}
		return nil, fmt.Errorf("expected field '%v' to be an integer list, got %T", p.FullDotPath(path...), v)
	}
	sList := make([]int, len(iList))
	for i, ev := range iList {
		iv, err := value.IToInt(ev)
		if err != nil {
			return nil, fmt.Errorf("expected field '%v' to be an integer list, found an element of type %T", p.FullDotPath(path...), ev)
		}
		sList[i] = int(iv)
	}
	return sList, nil
}

// FieldIntMap accesses a field that is an object of arbitrary keys and
// integer values from the parsed config by its name and returns the value.
// Returns an error if the field is not found, or is not an object of integers.
func (p *ParsedConfig) FieldIntMap(path ...string) (map[string]int, error) {
	v, exists := p.Field(path...)
	if !exists {
		return nil, fmt.Errorf("field '%v' was not found in the config", p.FullDotPath(path...))
	}
	iMap, ok := v.(map[string]any)
	if !ok {
		if sMap, ok := v.(map[string]int); ok {
			return sMap, nil
		}
		return nil, fmt.Errorf("expected field '%v' to be an integer map, got %T", p.FullDotPath(path...), v)
	}
	sMap := make(map[string]int, len(iMap))
	for k, ev := range iMap {
		iv, err := value.IToInt(ev)
		if err != nil {
			return nil, fmt.Errorf("expected field '%v' to be an integer map, found an element of type %T", p.FullDotPath(path...), ev)
		}
		sMap[k] = int(iv)
	}
	return sMap, nil
}

// FieldFloat accesses a float field from the parsed config by its name and
// returns the value. Returns an error if the field is not found or is not a
// float.
func (p *ParsedConfig) FieldFloat(path ...string) (float64, error) {
	v, exists := p.Field(path...)
	if !exists {
		return 0, fmt.Errorf("field '%v' was not found in the config", p.FullDotPath(path...))
	}
	f, err := value.IGetNumber(v)
	if err != nil {
		return 0, fmt.Errorf("expected field '%v' to be a float, got %T", p.FullDotPath(path...), v)
	}
	return f, nil
}

// FieldFloatList accesses a field that is a list of floats from the parsed
// config by its name and returns the value. Returns an error if the field is
// not found, or is not a list of floats.
func (p *ParsedConfig) FieldFloatList(path ...string) ([]float64, error) {
	v, exists := p.Field(path...)
	if !exists {
		return nil, fmt.Errorf("field '%v' was not found in the config", p.FullDotPath(path...))
	}
	iList, ok := v.([]any)
	if !ok {
		if sList, ok := v.([]float64); ok {
			return sList, nil
		}
		return nil, fmt.Errorf("expected field '%v' to be an float list, got %T", p.FullDotPath(path...), v)
	}
	sList := make([]float64, len(iList))
	for i, ev := range iList {
		var err error
		if sList[i], err = value.IGetNumber(ev); err != nil {
			return nil, fmt.Errorf("expected field '%v' to be an float list, found an element of type %T", p.FullDotPath(path...), ev)
		}
	}
	return sList, nil
}

// FieldFloatMap accesses a field that is an object of arbitrary keys and
// float values from the parsed config by its name and returns the value.
// Returns an error if the field is not found, or is not an object of floats.
func (p *ParsedConfig) FieldFloatMap(path ...string) (map[string]float64, error) {
	v, exists := p.Field(path...)
	if !exists {
		return nil, fmt.Errorf("field '%v' was not found in the config", p.FullDotPath(path...))
	}
	iMap, ok := v.(map[string]any)
	if !ok {
		if sMap, ok := v.(map[string]float64); ok {
			return sMap, nil
		}
		return nil, fmt.Errorf("expected field '%v' to be an float map, got %T", p.FullDotPath(path...), v)
	}
	sMap := make(map[string]float64, len(iMap))
	for k, ev := range iMap {
		var err error
		if sMap[k], err = value.IGetNumber(ev); err != nil {
			return nil, fmt.Errorf("expected field '%v' to be an float map, found an element of type %T", p.FullDotPath(path...), ev)
		}
	}
	return sMap, nil
}

// FieldBool accesses a bool field from the parsed config by its name and
// returns the value. Returns an error if the field is not found or is not a
// bool.
func (p *ParsedConfig) FieldBool(path ...string) (bool, error) {
	v, e := p.Field(path...)
	if !e {
		return false, fmt.Errorf("field '%v' was not found in the config", p.FullDotPath(path...))
	}
	b, ok := v.(bool)
	if !ok {
		return false, fmt.Errorf("expected field '%v' to be a bool, got %T", p.FullDotPath(path...), v)
	}
	return b, nil
}

// FieldObjectList accesses a field that is a list of objects from the parsed
// config by its name and returns the value as an array of *ParsedConfig types,
// where each one represents an object in the list. Returns an error if the
// field is not found, or is not a list of objects.
func (p *ParsedConfig) FieldObjectList(path ...string) ([]*ParsedConfig, error) {
	v, exists := p.Field(path...)
	if !exists {
		return nil, fmt.Errorf("field '%v' was not found in the config", p.FullDotPath(path...))
	}
	iList, ok := v.([]any)
	if !ok {
		return nil, fmt.Errorf("expected field '%v' to be a list, got %T", p.FullDotPath(path...), v)
	}
	var pList []any
	if pv, ok := p.providedAt(path...); ok {
		pList, _ = pv.([]any)
	}
	sList := make([]*ParsedConfig, len(iList))
	for i, ev := range iList {
		child := &ParsedConfig{
			generic: ev,
		}
		if i < len(pList) {
			child.provided = pList[i]
		}
		sList[i] = child
	}
	return sList, nil
}

// FieldObjectListOfLists accesses a field that is a list of lists of objects
// from the parsed config by its name and returns the value as an array of
// arrays of *ParsedConfig types, where each one represents an object in the
// list. Returns an error if the field is not found, or is not a list of lists
// of objects.
func (p *ParsedConfig) FieldObjectListOfLists(path ...string) ([][]*ParsedConfig, error) {
	v, exists := p.Field(path...)
	if !exists {
		return nil, fmt.Errorf("field '%v' was not found in the config", p.FullDotPath(path...))
	}
	iList, ok := v.([]any)
	if !ok {
		if sList, ok := v.([][]*ParsedConfig); ok {
			return sList, nil
		}
		return nil, fmt.Errorf("expected field '%v' to be a list of object lists, got %T", p.FullDotPath(path...), v)
	}
	var pList []any
	if pv, ok := p.providedAt(path...); ok {
		pList, _ = pv.([]any)
	}
	sList := make([][]*ParsedConfig, len(iList))
	for i, ev := range iList {
		var pInner []any
		if i < len(pList) {
			pInner, _ = pList[i].([]any)
		}
		switch t := ev.(type) {
		case []*ParsedConfig:
			sList[i] = t
		case []any:
			tmpList := make([]*ParsedConfig, len(t))
			for j, evv := range t {
				child := &ParsedConfig{
					generic: evv,
				}
				if j < len(pInner) {
					child.provided = pInner[j]
				}
				tmpList[j] = child
			}
			sList[i] = tmpList
		}
	}
	return sList, nil
}

// FieldObjectMap accesses a field that is a map of objects from the parsed
// config by its name and returns the value as a map of *ParsedConfig types,
// where each one represents an object in the map. Returns an error if the
// field is not found, or is not a map of objects.
func (p *ParsedConfig) FieldObjectMap(path ...string) (map[string]*ParsedConfig, error) {
	v, exists := p.Field(path...)
	if !exists {
		return nil, fmt.Errorf("field '%v' was not found in the config", p.FullDotPath(path...))
	}
	iMap, ok := v.(map[string]any)
	if !ok {
		return nil, fmt.Errorf("expected field '%v' to be a map, got %T", p.FullDotPath(path...), v)
	}
	var pMap map[string]any
	if pv, ok := p.providedAt(path...); ok {
		pMap, _ = pv.(map[string]any)
	}
	sMap := make(map[string]*ParsedConfig, len(iMap))
	for i, ev := range iMap {
		child := &ParsedConfig{
			generic: ev,
		}
		if pv, ok := pMap[i]; ok {
			child.provided = pv
		}
		sMap[i] = child
	}
	return sMap, nil
}
