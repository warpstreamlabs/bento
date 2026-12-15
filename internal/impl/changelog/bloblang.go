package changelog

import (
	"fmt"

	"github.com/mitchellh/mapstructure"
	"github.com/r3labs/diff/v3"
	"go.uber.org/multierr"

	"github.com/warpstreamlabs/bento/public/bloblang"
)

func init() {
	diffSpec := bloblang.NewPluginSpec().
		Beta().
		Category("Object & Array Manipulation").
		Description(`Create a diff by comparing the current value with the given one. Wraps the github.com/r3labs/diff/v3 package. See its [docs](https://pkg.go.dev/github.com/r3labs/diff/v3) for more information.`).
		Param(bloblang.NewAnyParam("other").Description("The value to compare against."))

	if err := bloblang.RegisterMethodV2("diff", diffSpec, func(args *bloblang.ParsedParams) (bloblang.Method, error) {
		other, err := args.Get("other")
		if err != nil {
			return nil, err
		}

		return func(v any) (any, error) {
			if v == nil {
				return nil, nil
			}
			cl, err := diff.Diff(v, other, diff.AllowTypeMismatch(true))
			if err != nil {
				return nil, err
			}

			var result []map[string]any
			if err := mapstructure.Decode(cl, &result); err != nil {
				return nil, err
			}

			return result, nil
		}, nil
	}); err != nil {
		panic(err)
	}

	patchSpec := bloblang.NewPluginSpec().
		Beta().
		Category("Object & Array Manipulation").
		Description(`Create a diff by comparing the current value with the given one. Wraps the github.com/r3labs/diff/v3 package. See its [docs](https://pkg.go.dev/github.com/r3labs/diff/v3) for more information.`).
		Param(bloblang.NewAnyParam("changelog").Description("The changelog to apply."))

	if err := bloblang.RegisterMethodV2("patch", patchSpec, func(args *bloblang.ParsedParams) (bloblang.Method, error) {
		clog, err := args.Get("changelog")
		if err != nil {
			return nil, err
		}

		var cl diff.Changelog
		if err := mapstructure.Decode(clog, &cl); err != nil {
			return nil, err
		}

		return func(v any) (any, error) {
			if v == nil {
				return nil, nil
			}

			pl, err := safePatch(cl, &v)
			if err != nil {
				return nil, err
			}

			if pl.HasErrors() {
				var e error
				for _, ple := range pl {
					if ple.Errors != nil {
						if err := multierr.Append(e, ple.Errors); err != nil {
							return nil, err
						}
					}
				}

				return nil, e
			}

			return v, nil
		}, nil
	}); err != nil {
		panic(err)
	}
}

// safePatch applies a changelog to target, converting any panic raised by the
// underlying reflection based patcher into an error. The patcher panics when it
// tries to grow a slice held within an interface value (e.g. an array inside a
// structured message), which would otherwise crash the whole process.
func safePatch(cl diff.Changelog, target any) (pl diff.PatchLog, err error) {
	defer func() {
		if r := recover(); r != nil {
			err = fmt.Errorf("failed to apply changelog: %v", r)
		}
	}()
	pl = diff.Patch(cl, target)
	return
}
