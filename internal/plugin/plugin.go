package plugin

import (
	"archive/zip"
	"context"
	"errors"
	"fmt"
	"io/fs"
	"path/filepath"
	"strings"

	"github.com/warpstreamlabs/bento/internal/bundle"
	"github.com/warpstreamlabs/bento/internal/filepath/ifs"
	"github.com/warpstreamlabs/bento/internal/plugin/runtime"
)

var GlobalRuntime runtime.Runtime = &noopRuntime{}

type noopRuntime struct{}

var errNoPluginRuntime = errors.New("no plugin runtime enabled")

func (n *noopRuntime) Register(_ *runtime.Manifest, _ runtime.Source) (runtime.Plugin, error) {
	return nil, errNoPluginRuntime
}

func (n *noopRuntime) Close(_ context.Context) error {
	return nil
}

// Register registers a plugin with env using the global runtime.
func Register(env *bundle.Environment, manifest *runtime.Manifest, source runtime.Source) error {
	p, err := GlobalRuntime.Register(manifest, source)
	if err != nil {
		return fmt.Errorf("plugin %v failed to register: %w", manifest.Name, err)
	}

	if err := p.RegisterWith(env); err != nil {
		return fmt.Errorf("plugin %v: failed to register with environment: %w", manifest.Name, err)
	}

	return nil
}

func InitPlugins(ctx context.Context, env *bundle.Environment, rt runtime.Runtime, pluginPaths ...string) ([]string, error) {
	if len(pluginPaths) == 0 {
		return nil, nil
	}

	var lints []string
	for _, path := range pluginPaths {
		stat, err := ifs.OS().Stat(path)
		if err != nil {
			return nil, fmt.Errorf("plugin %v: failed to stat path: %w", path, err)
		}

		var source runtime.Source
		var manifestBytes []byte

		switch {
		case stat.IsDir():
			source = runtime.DirSource(path)
			manifestBytes, err = ifs.ReadFile(ifs.OS(), filepath.Join(path, "plugin.yaml"))
		case strings.EqualFold(filepath.Ext(path), ".bpz"):
			archive, zipErr := zip.OpenReader(path)
			if zipErr != nil {
				return nil, fmt.Errorf("plugin %v: failed to open bpz: %w", path, zipErr)
			}
			// NOTE(gregfurman): this will only close opened ZIP archives at the end of InitPlugins.
			// While kinda unideal, this allows us to map an archive to the currently supported [runtime.Source]
			// implementations without needing much extra code.
			defer archive.Close()

			source = runtime.FSSource{FS: archive}
			manifestBytes, err = fs.ReadFile(archive, "plugin.yaml")
		default:
			return nil, fmt.Errorf("plugin %v: must be a directory or .bpz file", path)
		}

		if err != nil {
			return nil, fmt.Errorf("plugin %v: failed to read manifest: %w", path, err)
		}

		manifest, manifestLints, err := runtime.ReadManifestYAML(manifestBytes)
		if err != nil {
			return nil, fmt.Errorf("plugin %v: %w", path, err)
		}

		for _, l := range manifestLints {
			lints = append(lints, fmt.Sprintf("plugin %v: %v", path, l))
		}

		plugin, err := rt.Register(manifest, source)
		if err != nil {
			return nil, fmt.Errorf("plugin %v failed to register: %w", manifest.Name, err)
		}

		if err := plugin.RegisterWith(env); err != nil {
			return nil, fmt.Errorf("plugin %v: failed to register with environment: %w", manifest.Name, err)
		}

	}

	return lints, nil
}
