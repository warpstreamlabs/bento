package pure

import (
	"context"
	"fmt"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/warpstreamlabs/bento/public/service"
)

func TestMemoryCache(t *testing.T) {
	defConf, err := memCacheConfig().ParseYAML(``, nil)
	require.NoError(t, err)

	c, err := newMemCacheFromConfig(defConf)
	require.NoError(t, err)

	ctx := context.Background()

	expErr := service.ErrKeyNotFound
	if _, act := c.Get(ctx, "foo"); act != expErr {
		t.Errorf("Wrong error returned: %v != %v", act, expErr)
	}

	exists, err := c.Exists(ctx, "foo")
	require.NoError(t, err)
	require.False(t, exists)

	if err = c.Set(ctx, "foo", []byte("1"), nil); err != nil {
		t.Error(err)
	}

	exp := "1"
	if act, err := c.Get(ctx, "foo"); err != nil {
		t.Error(err)
	} else if string(act) != exp {
		t.Errorf("Wrong result: %v != %v", string(act), exp)
	}

	exists, err = c.Exists(ctx, "foo")
	require.NoError(t, err)
	require.True(t, exists)

	if err = c.Add(ctx, "bar", []byte("2"), nil); err != nil {
		t.Error(err)
	}

	exp = "2"
	if act, err := c.Get(ctx, "bar"); err != nil {
		t.Error(err)
	} else if string(act) != exp {
		t.Errorf("Wrong result: %v != %v", string(act), exp)
	}

	exists, err = c.Exists(ctx, "bar")
	require.NoError(t, err)
	require.True(t, exists)

	expErr = service.ErrKeyAlreadyExists
	if act := c.Add(ctx, "foo", []byte("2"), nil); expErr != act {
		t.Errorf("Wrong error returned: %v != %v", act, expErr)
	}

	if err = c.Set(ctx, "foo", []byte("3"), nil); err != nil {
		t.Error(err)
	}

	exp = "3"
	if act, err := c.Get(ctx, "foo"); err != nil {
		t.Error(err)
	} else if string(act) != exp {
		t.Errorf("Wrong result: %v != %v", string(act), exp)
	}

	exists, err = c.Exists(ctx, "foo")
	require.NoError(t, err)
	require.True(t, exists)

	if err = c.Delete(ctx, "foo"); err != nil {
		t.Error(err)
	}

	if _, err = c.Get(ctx, "foo"); err != service.ErrKeyNotFound {
		t.Errorf("Wrong error returned: %v != %v", err, service.ErrKeyNotFound)
	}

	exists, err = c.Exists(ctx, "foo")
	require.NoError(t, err)
	require.False(t, exists)
}

func TestMemoryCacheKeys(t *testing.T) {
	ctx := t.Context()

	for _, nShards := range []int{1, 16} {
		t.Run(fmt.Sprintf("%v shards", nShards), func(t *testing.T) {
			c := newMemCache(0, 0, nShards, map[string]string{"foo": "1"})

			require.NoError(t, c.Set(ctx, "bar", []byte("2"), nil))
			require.NoError(t, c.Add(ctx, "baz", []byte("3"), nil))

			var keys []string
			for k, err := range c.Keys(ctx) {
				require.NoError(t, err)
				keys = append(keys, k)
			}
			assert.ElementsMatch(t, []string{"foo", "bar", "baz"}, keys)

			require.NoError(t, c.Delete(ctx, "bar"))

			keys = nil
			for k, err := range c.Keys(ctx) {
				require.NoError(t, err)
				keys = append(keys, k)
			}
			assert.ElementsMatch(t, []string{"foo", "baz"}, keys)
		})
	}
}

func TestMemoryCacheKeysExpired(t *testing.T) {
	ctx := t.Context()

	// A long compaction interval so that expired items are retained but
	// considered expired by reads.
	c := newMemCache(time.Hour, time.Hour, 1, nil)

	ttl := time.Millisecond
	require.NoError(t, c.Set(ctx, "expires", []byte("1"), &ttl))
	require.NoError(t, c.Set(ctx, "remains", []byte("2"), nil))

	<-time.After(time.Millisecond * 50)

	var keys []string
	for k, err := range c.Keys(ctx) {
		require.NoError(t, err)
		keys = append(keys, k)
	}
	assert.ElementsMatch(t, []string{"remains"}, keys)
}

func TestMemoryCacheCompaction(t *testing.T) {
	defConf, err := memCacheConfig().ParseYAML(`
default_ttl: 0s
compaction_interval: 1ns
`, nil)
	require.NoError(t, err)

	c, err := newMemCacheFromConfig(defConf)
	require.NoError(t, err)

	ctx := context.Background()

	_, err = c.Get(ctx, "foo")
	assert.Equal(t, service.ErrKeyNotFound, err)

	err = c.Set(ctx, "foo", []byte("1"), nil)
	require.NoError(t, err)

	_, err = c.Get(ctx, "foo")
	assert.Equal(t, service.ErrKeyNotFound, err)

	<-time.After(time.Millisecond * 50)

	// This should trigger compaction.
	err = c.Add(ctx, "bar", []byte("2"), nil)
	require.NoError(t, err)

	_, err = c.Get(ctx, "bar")
	assert.Equal(t, service.ErrKeyNotFound, err)
}

func TestMemoryCacheAddExpiredKey(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx := t.Context()

		// A long compaction interval so that expired items are retained.
		c := newMemCache(time.Minute, time.Hour, 1, nil)

		require.NoError(t, c.Add(ctx, "foo", []byte("1"), nil))
		require.Equal(t, service.ErrKeyAlreadyExists, c.Add(ctx, "foo", []byte("2"), nil))

		time.Sleep(time.Minute + time.Second)

		require.NoError(t, c.Add(ctx, "foo", []byte("3"), nil))
		act, err := c.Get(ctx, "foo")
		require.NoError(t, err)
		assert.Equal(t, "3", string(act))

		// The new item has a ttl of its own.
		time.Sleep(time.Second * 30)
		require.Equal(t, service.ErrKeyAlreadyExists, c.Add(ctx, "foo", []byte("4"), nil))

		// A ttl given to the call is used in place of the default.
		ttl := time.Second
		require.NoError(t, c.Add(ctx, "bar", []byte("1"), &ttl))
		time.Sleep(time.Second * 2)
		require.NoError(t, c.Add(ctx, "bar", []byte("2"), &ttl))
	})
}

func TestMemoryCacheAddNeverExpires(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx := t.Context()

		// Init values do not expire.
		c := newMemCache(time.Minute, time.Hour, 1, map[string]string{"foo": "bar"})
		time.Sleep(time.Hour * 2)
		require.Equal(t, service.ErrKeyAlreadyExists, c.Add(ctx, "foo", []byte("1"), nil))

		// Nothing expires when compaction is disabled.
		c = newMemCache(time.Minute, 0, 1, nil)
		require.NoError(t, c.Add(ctx, "foo", []byte("1"), nil))
		time.Sleep(time.Hour * 2)
		require.Equal(t, service.ErrKeyAlreadyExists, c.Add(ctx, "foo", []byte("2"), nil))
	})
}

func TestMemoryCacheCompactionOnRejectedAdd(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx := t.Context()

		c := newMemCache(time.Minute, time.Minute*5, 1, map[string]string{"foo": "bar"})
		require.NoError(t, c.Add(ctx, "expires", []byte("1"), nil))

		time.Sleep(time.Minute * 6)

		// This should trigger compaction.
		require.Equal(t, service.ErrKeyAlreadyExists, c.Add(ctx, "foo", []byte("2"), nil))
		assert.NotContains(t, c.shards[0].items, "expires")
		assert.Contains(t, c.shards[0].items, "foo")
	})
}

func TestMemoryCacheInitValues(t *testing.T) {
	defConf, err := memCacheConfig().ParseYAML(`
default_ttl: 0s
compaction_interval: ""
init_values:
  foo: bar
  foo2: bar2
`, nil)
	require.NoError(t, err)

	c, err := newMemCacheFromConfig(defConf)
	require.NoError(t, err)

	ctx := context.Background()

	exp := "bar"
	if act, err := c.Get(ctx, "foo"); err != nil {
		t.Error(err)
	} else if string(act) != exp {
		t.Errorf("Wrong result: %v != %v", string(act), exp)
	}

	// This should trigger compaction.
	if err = c.Add(ctx, "foo3", []byte("bar3"), nil); err != nil {
		t.Error(err)
	}

	exp = "bar"
	if act, err := c.Get(ctx, "foo"); err != nil {
		t.Error(err)
	} else if string(act) != exp {
		t.Errorf("Wrong result: %v != %v", string(act), exp)
	}

	exp = "bar2"
	if act, err := c.Get(ctx, "foo2"); err != nil {
		t.Error(err)
	} else if string(act) != exp {
		t.Errorf("Wrong result: %v != %v", string(act), exp)
	}
}

func TestMemoryCacheCompactionOnRead(t *testing.T) {
	defConf, err := memCacheConfig().ParseYAML(`
default_ttl: 0s
compaction_interval: 1ns
`, nil)
	require.NoError(t, err)

	c, err := newMemCacheFromConfig(defConf)
	require.NoError(t, err)

	ctx := context.Background()

	expErr := service.ErrKeyNotFound
	if _, act := c.Get(ctx, "foo"); act != expErr {
		t.Errorf("Wrong error returned: %v != %v", act, expErr)
	}

	if err = c.Set(ctx, "foo", []byte("1"), nil); err != nil {
		t.Error(err)
	}

	<-time.After(time.Millisecond * 50)

	// This should trigger compaction.
	if _, act := c.Get(ctx, "foo"); act != expErr {
		t.Errorf("Wrong error returned: %v != %v", act, expErr)
	}
}

//------------------------------------------------------------------------------

func BenchmarkMemoryShards1(b *testing.B) {
	defConf, err := memCacheConfig().ParseYAML(`
default_ttl: 0s
compaction_interval: ""
`, nil)
	require.NoError(b, err)

	c, err := newMemCacheFromConfig(defConf)
	require.NoError(b, err)

	ctx := context.Background()

	b.ResetTimer()

	for i := 0; i < b.N; i++ {
		key, value := fmt.Sprintf("key%v", i), fmt.Appendf(nil, "foo%v", i)

		assert.NoError(b, c.Set(ctx, key, value, nil))

		res, err := c.Get(ctx, key)
		require.NoError(b, err)
		assert.Equal(b, value, res)
	}
}

func BenchmarkMemoryShards10(b *testing.B) {
	defConf, err := memCacheConfig().ParseYAML(`
default_ttl: 0s
compaction_interval: ""
shards: 10
`, nil)
	require.NoError(b, err)

	c, err := newMemCacheFromConfig(defConf)
	require.NoError(b, err)

	ctx := context.Background()

	b.ResetTimer()

	for i := 0; i < b.N; i++ {
		key, value := fmt.Sprintf("key%v", i), fmt.Appendf(nil, "foo%v", i)

		assert.NoError(b, c.Set(ctx, key, value, nil))

		res, err := c.Get(ctx, key)
		require.NoError(b, err)
		assert.Equal(b, value, res)
	}
}

func BenchmarkMemoryShards100(b *testing.B) {
	defConf, err := memCacheConfig().ParseYAML(`
default_ttl: 0s
compaction_interval: ""
shards: 10
`, nil)
	require.NoError(b, err)

	c, err := newMemCacheFromConfig(defConf)
	require.NoError(b, err)

	ctx := context.Background()

	b.ResetTimer()

	for i := 0; i < b.N; i++ {
		key, value := fmt.Sprintf("key%v", i), fmt.Appendf(nil, "foo%v", i)

		assert.NoError(b, c.Set(ctx, key, value, nil))

		res, err := c.Get(ctx, key)
		require.NoError(b, err)
		assert.Equal(b, value, res)
	}
}
