package message

import (
	"fmt"
	"sync"
	"testing"

	"github.com/Jeffail/gabs/v2"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestConcurrentMutationsFromNil(t *testing.T) {
	source := newMessageBytes(nil)
	kickOffChan := make(chan struct{})

	var wg sync.WaitGroup
	for range 100 {
		wg.Go(func() {
			<-kickOffChan

			local := source.ShallowCopy()
			local.MetaSetMut("foo", "bar")
			local.MetaSetMut("bar", "baz")
			_ = local.MetaIterMut(func(k string, v any) error {
				return nil
			})
			local.MetaDelete("foo")

			local.SetBytes([]byte(`new thing`))
			local.SetStructuredMut(map[string]any{
				"foo": "bar",
			})

			vThing, err := local.AsStructuredMut()
			require.NoError(t, err)

			_, err = gabs.Wrap(vThing).Set("baz", "foo")
			require.NoError(t, err)

			vBytes := local.AsBytes()
			assert.Equal(t, `{"foo":"baz"}`, string(vBytes))
		})
	}

	close(kickOffChan)
	wg.Wait()
}

func TestConcurrentMutationsFromStructured(t *testing.T) {
	source := newMessageBytes(nil)
	source.MetaSetMut("foo", "foo1")
	source.MetaSetMut("bar", "bar1")
	source.SetStructuredMut(map[string]any{
		"foo": "bar",
	})

	kickOffChan := make(chan struct{})

	var wg sync.WaitGroup
	for range 100 {
		wg.Go(func() {
			<-kickOffChan

			local := source.ShallowCopy()
			local.MetaSetMut("foo", "foo2")

			v, exists := local.MetaGetMut("foo")
			assert.True(t, exists)
			assert.Equal(t, "foo2", v)

			v, exists = local.MetaGetMut("bar")
			assert.True(t, exists)
			assert.Equal(t, "bar1", v)

			_ = local.MetaIterMut(func(k string, v any) error {
				return nil
			})
			local.MetaDelete("foo")

			_, exists = local.MetaGetMut("foo")
			assert.False(t, exists)

			vThing, err := local.AsStructuredMut()
			require.NoError(t, err)

			_, err = gabs.Wrap(vThing).Set("baz", "foo")
			require.NoError(t, err)

			vBytes := local.AsBytes()
			assert.Equal(t, `{"foo":"baz"}`, string(vBytes))

			vThingMore, err := local.AsStructuredMut()
			require.NoError(t, err)

			_, err = gabs.Wrap(vThingMore).Set("meow", "foo")
			require.NoError(t, err)

			vBytes = local.AsBytes()
			assert.Equal(t, `{"foo":"meow"}`, string(vBytes))
		})
	}

	close(kickOffChan)
	wg.Wait()
}

func TestSetNil(t *testing.T) {
	source := newMessageBytes(nil)
	source.SetStructured(map[string]any{
		"foo": "bar",
	})

	v, err := source.AsStructured()
	require.NoError(t, err)
	assert.Equal(t, map[string]any{"foo": "bar"}, v)

	source.SetStructured(nil)

	v, err = source.AsStructured()
	require.NoError(t, err)
	assert.Nil(t, v)
}

func setField(t *testing.T, d *messageData, value string) {
	t.Helper()
	v, err := d.AsStructuredMut()
	require.NoError(t, err)
	v.(map[string]any)["a"] = value
}

func getField(t *testing.T, d *messageData) any {
	t.Helper()
	v, err := d.AsStructured()
	require.NoError(t, err)
	return v.(map[string]any)["a"]
}

// A shallow copy must not observe mutations made to its source after the copy
// was taken, whatever the source's own history.
func TestShallowCopyIsolatedFromSourceMutations(t *testing.T) {
	t.Run("structured decoded from bytes", func(t *testing.T) {
		source := newMessageBytes([]byte(`{"a":"x"}`))
		setField(t, source, "x1")

		local := source.ShallowCopy()
		setField(t, source, "x2")

		assert.Equal(t, "x1", getField(t, local))
		assert.Equal(t, "x2", getField(t, source))
	})

	t.Run("structured set as mutable", func(t *testing.T) {
		source := newMessageBytes(nil)
		source.SetStructuredMut(map[string]any{"a": "x"})

		local := source.ShallowCopy()
		setField(t, source, "x2")

		assert.Equal(t, "x", getField(t, local))
		assert.Equal(t, "x2", getField(t, source))
	})

	t.Run("metadata set on the source", func(t *testing.T) {
		source := newMessageBytes(nil)
		source.MetaSetMut("k", "1")

		local := source.ShallowCopy()
		source.MetaSetMut("k", "2")

		v, _ := local.MetaGetMut("k")
		assert.Equal(t, "1", v)
		v, _ = source.MetaGetMut("k")
		assert.Equal(t, "2", v)
	})

	t.Run("metadata deleted on the source", func(t *testing.T) {
		source := newMessageBytes(nil)
		source.MetaSetMut("k", "1")

		local := source.ShallowCopy()
		source.MetaDelete("k")

		v, exists := local.MetaGetMut("k")
		assert.True(t, exists)
		assert.Equal(t, "1", v)
		_, exists = source.MetaGetMut("k")
		assert.False(t, exists)
	})
}

// Once a copy has cloned its structured data, it owns the clone: further
// mutations must not clone it again, otherwise a reference obtained from an
// earlier AsStructuredMut call is silently detached from the message.
func TestAsStructuredMutClonesOnce(t *testing.T) {
	source := newMessageBytes(nil)
	source.SetStructured(map[string]any{"a": "x"})

	local := source.ShallowCopy()

	first, err := local.AsStructuredMut()
	require.NoError(t, err)

	second, err := local.AsStructuredMut()
	require.NoError(t, err)

	first.(map[string]any)["a"] = "y"
	assert.Equal(t, "y", second.(map[string]any)["a"])
	assert.Equal(t, "y", getField(t, local))
	assert.Equal(t, "x", getField(t, source))
}

// A copy that was mutated owns its data and is writable again, so a copy taken
// from it must still be isolated from its later mutations.
func TestShallowCopyOfMutatedCopy(t *testing.T) {
	root := newMessageBytes(nil)
	root.SetStructured(map[string]any{"a": "x"})

	source := root.ShallowCopy()
	setField(t, source, "y1")

	local := source.ShallowCopy()
	setField(t, source, "y2")

	assert.Equal(t, "y1", getField(t, local))
	assert.Equal(t, "y2", getField(t, source))
	assert.Equal(t, "x", getField(t, root))
}

// Ten successive mutations of a shallow copy of a 50 key document.
func BenchmarkShallowCopyConsecutiveMutations(b *testing.B) {
	doc := map[string]any{}
	for i := range 50 {
		doc[fmt.Sprintf("k%d", i)] = map[string]any{"x": "y", "n": float64(i), "l": []any{"a", "b", "c"}}
	}
	source := newMessageBytes(nil)
	source.SetStructured(doc)

	b.ReportAllocs()
	for b.Loop() {
		local := source.ShallowCopy()
		for j := range 10 {
			v, err := local.AsStructuredMut()
			if err != nil {
				b.Fatal(err)
			}
			v.(map[string]any)["k0"] = float64(j)
		}
	}
}
