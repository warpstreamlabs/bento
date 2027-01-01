package wazerov1

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"io/fs"
	"path"
	"path/filepath"
	"slices"
	"strings"

	"github.com/tetratelabs/wazero"
	"github.com/tetratelabs/wazero/api"
	"github.com/tetratelabs/wazero/imports/wasi_snapshot_preview1"

	"github.com/warpstreamlabs/bento/internal/bundle"
	"github.com/warpstreamlabs/bento/internal/filepath/ifs"
	"github.com/warpstreamlabs/bento/internal/plugin"
	"github.com/warpstreamlabs/bento/internal/plugin/runtime"
	logv1 "github.com/warpstreamlabs/bento/internal/plugin/runtime/wazero_v1/log_v1"
)

const (
	pluginProcessFn      = "process"
	pluginProcessBatchFn = "process_batch"
	pluginInitFn         = "init_plugin"

	pluginMallocFn = "malloc"
	pluginFreeFn   = "free"
)

var _ runtime.Runtime = (*WazeroRuntime)(nil)

func init() {
	plugin.GlobalRuntime = NewPluginRuntime()
}

// WazeroRuntime runs plugins with wazero.
type WazeroRuntime struct {
	plugins []*wazeroPlugin
}

func NewPluginRuntime() *WazeroRuntime {
	return &WazeroRuntime{}
}

func (rt *WazeroRuntime) Register(manifest *runtime.Manifest, source runtime.Source) (runtime.Plugin, error) {
	spec, err := manifest.ComponentSpec()
	if err != nil {
		return nil, err
	}

	conf := manifest.Runtime.Wasm
	moduleConf, err := toModuleConfig(conf)
	if err != nil {
		return nil, err
	}

	runtimeConf, err := toRuntimeConfig(conf)
	if err != nil {
		return nil, err
	}

	wasmPath := conf.Path
	if wasmPath == "" {
		wasmPath = "plugin.wasm"
	}

	var wasm []byte
	switch s := source.(type) {
	case runtime.DirSource:
		wasm, err = ifs.ReadFile(ifs.OS(), filepath.Join(string(s), wasmPath))
	case runtime.FSSource:
		wasm, err = fs.ReadFile(s.FS, path.Clean(wasmPath))
	case runtime.ByteSource:
		wasm = s
	default:
		err = fmt.Errorf("unsupported plugin source: %T", source)
	}
	if err != nil {
		return nil, err
	}

	var hosts []hostModuleProvider
	if conf.Logger.Enabled {
		hosts = append(hosts, logv1.New(manifest.Name))
	}

	ldr := &loader{
		runtimeConf: runtimeConf,
		moduleConf:  moduleConf,
		wasm:        wasm,
		hostModules: hosts,
	}

	// Compilation is deferred until the plugin is first used, and its result
	// is cached.
	p := &wazeroPlugin{spec: spec, loader: ldr}

	rt.plugins = append(rt.plugins, p)

	return p, nil
}

func (rt *WazeroRuntime) Close(ctx context.Context) error {
	var errs []error
	for _, p := range rt.plugins {
		errs = append(errs, p.Close(ctx))
	}
	rt.plugins = nil

	return errors.Join(errs...)
}

//------------------------------------------------------------------------------

type hostModuleProvider interface {
	Name() string
	Instantiate(ctx context.Context, rt wazero.Runtime, nm bundle.NewManagement) (api.Module, error)
}

type compiledPlugin struct {
	runtime  wazero.Runtime
	compiled wazero.CompiledModule
	config   wazero.ModuleConfig

	hosts []hostModuleProvider

	processFn string
}

func (c *compiledPlugin) Close(ctx context.Context) error {
	return c.runtime.Close(ctx)
}

type loader struct {
	wasm        []byte
	runtimeConf wazero.RuntimeConfig
	moduleConf  wazero.ModuleConfig

	hostModules []hostModuleProvider
}

func (l *loader) compile(ctx context.Context) (_ *compiledPlugin, err error) {
	rt := wazero.NewRuntimeWithConfig(ctx, l.runtimeConf)
	defer func() {
		if err != nil {
			_ = rt.Close(ctx)
		}
	}()

	if _, err = wasi_snapshot_preview1.Instantiate(ctx, rt); err != nil {
		return nil, err
	}

	compiled, err := rt.CompileModule(ctx, l.wasm)
	if err != nil {
		return nil, fmt.Errorf("failed to compile module: %w", err)
	}

	if _, ok := compiled.ExportedMemories()["memory"]; !ok {
		err = errors.New("wasm guest plugin missing required export: memory")
		return nil, err
	}

	defs := compiled.ExportedFunctions()

	processFn := pluginProcessFn
	if _, batched := defs[pluginProcessBatchFn]; batched {
		processFn = pluginProcessBatchFn
	}

	if err = hasExportedFunctions(defs, pluginMallocFn, pluginFreeFn, processFn); err != nil {
		return nil, err
	}

	if err = hasExportSignatures(defs); err != nil {
		return nil, err
	}

	if err := hasHostModules(compiled.ImportedFunctions(), l.hostModules); err != nil {
		return nil, err
	}

	return &compiledPlugin{
		runtime:   rt,
		compiled:  compiled,
		config:    l.moduleConf,
		hosts:     l.hostModules,
		processFn: processFn,
	}, nil
}

func hasExportedFunctions(defs map[string]api.FunctionDefinition, required ...string) error {
	var missing []string
	for _, name := range required {
		if _, ok := defs[name]; !ok {
			missing = append(missing, name)
		}
	}

	if len(missing) > 0 {
		return fmt.Errorf("wasm guest plugin missing required exports: [%s]", strings.Join(missing, ", "))
	}

	return nil
}

func hasHostModules(imports []api.FunctionDefinition, enabled []hostModuleProvider) error {
	var missing []string
	for _, def := range imports {
		name, _, _ := def.Import()
		if name == wasi_snapshot_preview1.ModuleName || slices.Contains(missing, name) ||
			slices.ContainsFunc(enabled, func(hm hostModuleProvider) bool { return hm.Name() == name }) {
			continue
		}
		missing = append(missing, name)
	}

	if len(missing) > 0 {
		slices.Sort(missing)
		return fmt.Errorf("wasm guest plugin imports host modules not enabled in its manifest: [%s]", strings.Join(missing, ", "))
	}
	return nil
}

type signature struct {
	params, results []api.ValueType
}

// exportSignatures are the signatures of each export in abi.wat. free may also
// take only an address, as C's free does, such as the free TinyGo exports.
var exportSignatures = map[string][]signature{
	pluginMallocFn:       {{params: []api.ValueType{api.ValueTypeI32}, results: []api.ValueType{api.ValueTypeI32}}},
	pluginFreeFn:         {{params: []api.ValueType{api.ValueTypeI32, api.ValueTypeI32}}, {params: []api.ValueType{api.ValueTypeI32}}},
	pluginInitFn:         {{params: []api.ValueType{api.ValueTypeI32, api.ValueTypeI32}, results: []api.ValueType{api.ValueTypeI64}}},
	pluginProcessFn:      {{params: []api.ValueType{api.ValueTypeI32, api.ValueTypeI32}, results: []api.ValueType{api.ValueTypeI64}}},
	pluginProcessBatchFn: {{params: []api.ValueType{api.ValueTypeI32, api.ValueTypeI32}, results: []api.ValueType{api.ValueTypeI64}}},
	"_initialize":        {{}},
}

// hasExportSignatures returns an error naming each export of the ABI whose
// signature doesn't match abi.wat.
func hasExportSignatures(defs map[string]api.FunctionDefinition) error {
	var invalid []string
	for name, sigs := range exportSignatures {
		def, ok := defs[name]
		if !ok {
			continue
		}
		if !slices.ContainsFunc(sigs, func(sig signature) bool {
			return slices.Equal(def.ParamTypes(), sig.params) && slices.Equal(def.ResultTypes(), sig.results)
		}) {
			invalid = append(invalid, name)
		}
	}

	if len(invalid) > 0 {
		slices.Sort(invalid)
		return fmt.Errorf("wasm guest plugin exports with invalid signatures: [%s]", strings.Join(invalid, ", "))
	}
	return nil
}

//------------------------------------------------------------------------------

var errInvalidMount = errors.New("mounts require both a host_path and guest_path")

func toRuntimeConfig(conf runtime.WasmRuntimeConfig) (wazero.RuntimeConfig, error) {
	runtimeConf := wazero.NewRuntimeConfig().WithCloseOnContextDone(true)
	if conf.Memory.MaxPages > 0 {
		runtimeConf = runtimeConf.WithMemoryLimitPages(conf.Memory.MaxPages)
	}
	return runtimeConf, nil
}

func toModuleConfig(conf runtime.WasmRuntimeConfig) (wazero.ModuleConfig, error) {
	moduleConf := wazero.NewModuleConfig().
		WithName(""). // Anonymous for multiple instances
		WithStartFunctions("_initialize").
		WithSysWalltime().
		WithSysNanotime().
		WithRandSource(rand.Reader)

	fsConf := wazero.NewFSConfig()
	for _, mount := range conf.Mounts {
		if mount.HostPath == "" || mount.GuestPath == "" {
			return nil, errInvalidMount
		}

		isReadOnly := mount.ReadOnly == nil || *mount.ReadOnly
		if isReadOnly {
			fsConf = fsConf.WithReadOnlyDirMount(mount.HostPath, mount.GuestPath)
		} else {
			fsConf = fsConf.WithDirMount(mount.HostPath, mount.GuestPath)
		}
	}

	return moduleConf.WithFSConfig(fsConf), nil
}
