package recipepb_test

import (
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"

	workerv1 "github.com/carolsimone/continuo/pkg/proto/worker/v1"
	"github.com/carolsimone/continuo/pkg/recipe"
	"github.com/carolsimone/continuo/pkg/recipe/recipepb"
)

// filler gives every field of a value, at every level, a non-zero value of its
// own: a string names its field's path, a number counts up, a bool is true, a
// slice holds one element and a map one entry. Every value is different, so a
// mapping that crosses two fields shows. A kind of field the filler does not
// know fails the test, so a new kind of field has to be taught here.
type filler struct {
	t    *testing.T
	next uint32
}

func (f *filler) fill(path string, v reflect.Value) {
	f.t.Helper()
	switch v.Kind() {
	case reflect.String:
		v.SetString(path)
	case reflect.Bool:
		v.SetBool(true)
	case reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64:
		f.next++
		v.SetUint(uint64(f.next))
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
		f.next++
		v.SetInt(int64(f.next))
	case reflect.Slice:
		s := reflect.MakeSlice(v.Type(), 1, 1)
		f.fill(path+"[0]", s.Index(0))
		v.Set(s)
	case reflect.Map:
		require.Equal(f.t, reflect.String, v.Type().Key().Kind(), "%s: the filler fills maps keyed by strings only", path)
		m := reflect.MakeMap(v.Type())
		val := reflect.New(v.Type().Elem()).Elem()
		f.fill(path+"{}", val)
		m.SetMapIndex(reflect.ValueOf(path+"{key}").Convert(v.Type().Key()), val)
		v.Set(m)
	case reflect.Struct:
		for i := range v.NumField() {
			field := v.Type().Field(i)
			require.True(f.t, field.IsExported(), "%s.%s is unexported, so it can never be mapped", path, field.Name)
			f.fill(path+"."+field.Name, v.Field(i))
		}
	default:
		f.t.Fatalf("%s is a %s, a kind of field the filler does not know: teach it to the filler", path, v.Kind())
	}
}

// requireNoZero fails on any field, at any level, that holds its zero value,
// so a hole in the filler cannot hide a field the mapping drops.
func requireNoZero(t *testing.T, path string, v reflect.Value) {
	t.Helper()
	require.False(t, v.IsZero(), "%s is zero", path)
	switch v.Kind() {
	case reflect.Struct:
		for i := range v.NumField() {
			requireNoZero(t, path+"."+v.Type().Field(i).Name, v.Field(i))
		}
	case reflect.Slice:
		for i := range v.Len() {
			requireNoZero(t, fmt.Sprintf("%s[%d]", path, i), v.Index(i))
		}
	case reflect.Map:
		for _, k := range v.MapKeys() {
			requireNoZero(t, fmt.Sprintf("%s[%v]", path, k), v.MapIndex(k))
		}
	}
}

// requireEveryFieldSet fails on a field of the message, at any level, that
// the message leaves unset: a field of the wire message that nothing of the
// recipe feeds.
func requireEveryFieldSet(t *testing.T, path string, m protoreflect.Message) {
	t.Helper()
	fields := m.Descriptor().Fields()
	for i := range fields.Len() {
		fd := fields.Get(i)
		here := path + "." + string(fd.Name())
		require.True(t, m.Has(fd), "%s is not set: no field of recipe.Recipe feeds it", here)
		switch {
		case fd.IsMap():
			m.Get(fd).Map().Range(func(_ protoreflect.MapKey, v protoreflect.Value) bool {
				if fd.MapValue().Message() != nil {
					requireEveryFieldSet(t, here+"{}", v.Message())
				}
				return true
			})
		case fd.IsList() && fd.Message() != nil:
			list := m.Get(fd).List()
			for j := range list.Len() {
				requireEveryFieldSet(t, fmt.Sprintf("%s[%d]", here, j), list.Get(j).Message())
			}
		case fd.Message() != nil:
			requireEveryFieldSet(t, here, m.Get(fd).Message())
		}
	}
}

// A recipe whose every field is set survives the wire: encoded by
// execution-controller, sent as bytes and decoded by the worker, it comes out
// unchanged. A field added to recipe.Recipe, or to a type it holds, is filled
// here by reflection, so one that ToProto or FromProto does not map fails this
// test.
func TestARecipeWithEveryFieldSetSurvivesTheWire(t *testing.T) {
	var want recipe.Recipe
	(&filler{t: t}).fill("Recipe", reflect.ValueOf(&want).Elem())
	requireNoZero(t, "Recipe", reflect.ValueOf(want))

	msg := recipepb.ToProto(want)
	requireEveryFieldSet(t, "Recipe", msg.ProtoReflect())

	wire, err := proto.Marshal(msg)
	require.NoError(t, err)
	var received workerv1.Recipe
	require.NoError(t, proto.Unmarshal(wire, &received))

	assert.Equal(t, want, recipepb.FromProto(&received))
}

// pinnedRecipe and pinnedMessage are one recipe written twice by hand, each
// field with a value of its own: once as a recipe, once as the message a
// worker of any build reads it as. Neither is made by the mapping, so a mistake
// the mapping makes in both directions at once (two fields of one type swapped,
// say) cannot cancel out across a round trip, and a worker and an
// execution-controller of different builds keep reading each other's recipes.
// The pair sets every field of every type, so it is not a recipe Check accepts
// (an output has no cache key).
func pinnedRecipe() recipe.Recipe {
	return recipe.Recipe{
		Version: 1,
		Job: recipe.Job{
			Name: "job-name", Kind: "task", Labels: map[string]string{"run-id": "run-1"},
			StartTimeoutSeconds: 900, DeadlineSeconds: 4500, StopOnStartError: true,
		},
		Scratch: []string{"scratch-a"},
		Containers: []recipe.Container{{
			Name: "container-name", Init: true, Image: "registry/image@sha256:abc", Command: []string{"cmd", "arg"},
			Env:        []recipe.EnvVar{{Name: "ENV_NAME", Value: "env-value"}},
			Secrets:    []string{"secret-name"},
			SecretKeys: []recipe.SecretKey{{Env: "KEY_ENV", Secret: "key-secret", Key: "key-name"}}, //nolint:gosec // G101: names of a Secret and its key, not a value
			Mounts:     []recipe.Mount{{Scratch: "scratch-a", Path: "/mount/path", ReadOnly: true}},
			Profile:    recipe.ProfileBase,
		}},
		Inputs:  []recipe.File{{ID: "input-id", Scratch: "scratch-a", Name: "input.bin", Optional: true, CacheKey: "cache/key"}},
		Outputs: []recipe.File{{ID: "output-id", Scratch: "scratch-b", Name: "output.json", Optional: true, CacheKey: "output/cache"}},
	}
}

func pinnedMessage() *workerv1.Recipe {
	return &workerv1.Recipe{
		Version: 1,
		Job: &workerv1.RecipeJob{
			Name: "job-name", Kind: "task", Labels: map[string]string{"run-id": "run-1"},
			StartTimeoutSeconds: 900, DeadlineSeconds: 4500, StopOnStartError: true,
		},
		Scratch: []string{"scratch-a"},
		Containers: []*workerv1.RecipeContainer{{
			Name: "container-name", Init: true, Image: "registry/image@sha256:abc", Command: []string{"cmd", "arg"},
			Env:        []*workerv1.EnvVar{{Name: "ENV_NAME", Value: "env-value"}},
			Secrets:    []string{"secret-name"},
			SecretKeys: []*workerv1.RecipeSecretKey{{Env: "KEY_ENV", Secret: "key-secret", Key: "key-name"}}, //nolint:gosec // G101: names of a Secret and its key, not a value
			Mounts:     []*workerv1.Mount{{Scratch: "scratch-a", Path: "/mount/path", ReadOnly: true}},
			Profile:    "base",
		}},
		Inputs:  []*workerv1.RecipeFile{{Id: "input-id", Scratch: "scratch-a", Name: "input.bin", Optional: true, CacheKey: "cache/key"}},
		Outputs: []*workerv1.RecipeFile{{Id: "output-id", Scratch: "scratch-b", Name: "output.json", Optional: true, CacheKey: "output/cache"}},
	}
}

// Each direction is held to the pinned pair on its own, so the mapping cannot
// agree with itself on a reading another build does not share. The pair holds
// every field, so a field added to the recipe or the message fails here until
// it is added to both literals.
func TestEachDirectionOfTheMappingMatchesThePinnedPair(t *testing.T) {
	requireNoZero(t, "pinnedRecipe", reflect.ValueOf(pinnedRecipe()))
	requireEveryFieldSet(t, "pinnedMessage", pinnedMessage().ProtoReflect())

	encoded := recipepb.ToProto(pinnedRecipe())
	assert.True(t, proto.Equal(pinnedMessage(), encoded), "ToProto wrote\n%v\nwhere the pinned message is\n%v", encoded, pinnedMessage())
	assert.Equal(t, pinnedRecipe(), recipepb.FromProto(pinnedMessage()))
}

// The golden recipes are the recipes execution-controller writes for each kind
// of task; each survives the wire too.
func TestEveryGoldenRecipeSurvivesTheWire(t *testing.T) {
	paths, err := filepath.Glob("../testdata/*.recipe.json")
	require.NoError(t, err)
	require.NotEmpty(t, paths)
	for _, path := range paths {
		t.Run(filepath.Base(path), func(t *testing.T) {
			raw, err := os.ReadFile(path) //nolint:gosec // G304: path is a glob match under the recipe testdata, not external input
			require.NoError(t, err)
			want, err := recipe.Decode(raw)
			require.NoError(t, err)

			wire, err := proto.Marshal(recipepb.ToProto(want))
			require.NoError(t, err)
			var received workerv1.Recipe
			require.NoError(t, proto.Unmarshal(wire, &received))

			assert.Equal(t, want, recipepb.FromProto(&received))
		})
	}
}

// A recipe with nothing set stays empty, and a missing message reads as one.
func TestARecipeWithNothingSetStaysEmpty(t *testing.T) {
	assert.Equal(t, recipe.Recipe{}, recipepb.FromProto(recipepb.ToProto(recipe.Recipe{})))
	assert.Equal(t, recipe.Recipe{}, recipepb.FromProto(nil))
}

// The filler's values differ field by field, so a mapping that crosses two
// fields of one type cannot pass.
func TestTheFillerGivesEachFieldAValueOfItsOwn(t *testing.T) {
	var r recipe.Recipe
	(&filler{t: t}).fill("Recipe", reflect.ValueOf(&r).Elem())
	assert.NotEqual(t, r.Job.Name, r.Job.Kind)
	assert.NotEqual(t, r.Job.StartTimeoutSeconds, r.Job.DeadlineSeconds)
	assert.NotEqual(t, r.Inputs[0].ID, r.Outputs[0].ID)
}
