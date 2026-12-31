package config

import (
	"encoding/json"
	"fmt"
	"math"
	"os"
	"strings"
	"testing"

	"github.com/google/jsonschema-go/jsonschema"
	"github.com/stretchr/testify/require"
	"gopkg.in/yaml.v3"
)

const capacityModels = `models:
  a:
    cmd: echo a
    proxy: http://localhost:8080
    aliases: [alias-a]
    capacities: {ram: 4, gpu0: 2}
    evict_cost: 1
  b:
    cmd: echo b
    proxy: http://localhost:8081
    capacities: {ram: 6}
    evict_cost: 10
`
const capacityRouting = `routing:
  router:
    use: capacity
    settings:
      capacity:
        pools: {ram: 10, gpu0: 8}
`

const resizableModels = `contentionTTL: 30
models:
  main:
    cmd: echo main --port ${PORT}
    macros:
      flag: tuned
    capacities:
      vram: {min: 40, max: 80}
      ram: {min: 1, max: 2}
    resize:
      vram:
        resizeCmd: "resize --old ${OLD_CAPACITY} --new ${NEW_CAPACITY} --port ${PORT} --model ${MODEL_ID} --flag ${flag}"
      ram:
        growCmd: "grow ${OLD_CAPACITY} ${NEW_CAPACITY}"
        shrinkCmd: "shrink ${OLD_CAPACITY} ${NEW_CAPACITY}"
    evict_cost: 5
    contentionTTL: 0
  embed:
    cmd: echo embed --port ${PORT}
    capacities:
      vram: 10
`

const resizableRouting = `routing:
  router:
    use: capacity
    settings:
      capacity:
        pools: {vram: 96, ram: 4}
`

// TestConfig_Capacity checks pool requirements and zero-usage, zero-cost defaults.
func TestConfig_Capacity(t *testing.T) {
	cfg, err := LoadConfigFromReader(strings.NewReader(capacityModels + capacityRouting))
	require.NoError(t, err)
	require.Equal(t, "capacity", cfg.Routing.Router.Use)
	require.Equal(t, map[string]int64{"ram": 10, "gpu0": 8}, cfg.Routing.Router.Settings.Capacity.Pools)
	require.Equal(t, map[string]CapacitySpec{"ram": {Min: 4, Max: 4}, "gpu0": {Min: 2, Max: 2}}, cfg.Models["a"].Capacities)
	require.Zero(t, cfg.Models["b"].Capacities["gpu0"].Max)
	require.Equal(t, int64(10), cfg.Models["b"].EvictCost)
	require.Empty(t, cfg.Groups)
	require.Empty(t, cfg.Routing.Router.Settings.Groups)
	require.Nil(t, cfg.Matrix)
	require.Nil(t, cfg.Routing.Router.Settings.Matrix)
	for _, declaration := range []string{"", "    capacities: {}\n", "    capacities: {ram: 0}\n", "    evict_cost: 0\n"} {
		input := strings.Replace(capacityModels, "    capacities: {ram: 4, gpu0: 2}\n    evict_cost: 1\n", declaration, 1)
		cfg, err := LoadConfigFromReader(strings.NewReader(input + capacityRouting))
		require.NoError(t, err)
		require.Zero(t, cfg.Models["a"].EvictCost)
		require.Zero(t, cfg.Models["a"].Capacities["ram"].Max)
	}
}

// TestConfig_CapacityResizeContention checks ranged capacities, resize
// commands, macro expansion, and contentionTTL inheritance and override.
func TestConfig_CapacityResizeContention(t *testing.T) {
	cfg, err := LoadConfigFromReader(strings.NewReader(resizableModels + resizableRouting))
	require.NoError(t, err)
	require.Equal(t, 30, cfg.ContentionTTL)
	main := cfg.Models["main"]
	require.Equal(t, CapacitySpec{Min: 40, Max: 80}, main.Capacities["vram"])
	require.Equal(t, CapacitySpec{Min: 1, Max: 2}, main.Capacities["ram"])
	require.Equal(t, 0, main.ContentionTTL)
	require.Equal(t, 30, cfg.Models["embed"].ContentionTTL)
	require.Equal(t, "resize --old ${OLD_CAPACITY} --new ${NEW_CAPACITY} --port 5801 --model main --flag tuned", main.Resize["vram"].ResizeCmd)
	require.Equal(t, "grow ${OLD_CAPACITY} ${NEW_CAPACITY}", main.Resize["ram"].GrowCmd)
	require.Equal(t, "shrink ${OLD_CAPACITY} ${NEW_CAPACITY}", main.Resize["ram"].ShrinkCmd)

	// An omitted contentionTTL inherits the top-level value; an explicit 0
	// disables contention unloading for that model.
	cfg, err = LoadConfigFromReader(strings.NewReader(strings.Replace(resizableModels, "    contentionTTL: 0\n", "", 1) + resizableRouting))
	require.NoError(t, err)
	require.Equal(t, 30, cfg.Models["main"].ContentionTTL)
}

// TestConfig_CapacityResizeValidation covers malformed ranges, resize
// commands, and contention settings.
func TestConfig_CapacityResizeValidation(t *testing.T) {
	for _, tc := range []struct{ name, from, to, want string }{
		{"range missing max", "vram: {min: 40, max: 80}", "vram: {min: 40}", "must set both min and max"},
		{"range unknown key", "vram: {min: 40, max: 80}", "vram: {min: 40, max: 80, step: 1}", "unknown capacity setting"},
		{"range fraction min", "vram: {min: 40, max: 80}", "vram: {min: 40.5, max: 80}", "must be an integer"},
		{"range string max", "vram: {min: 40, max: 80}", "vram: {min: 40, max: '80'}", "must be an integer"},
		{"range null", "vram: {min: 40, max: 80}", "vram: null", "must be an integer or a {min, max} mapping"},
		{"range array", "vram: {min: 40, max: 80}", "vram: [40, 80]", "must be an integer or a {min, max} mapping"},
		{"range negative", "vram: {min: 40, max: 80}", "vram: {min: -1, max: 80}", "must be a nonnegative integer"},
		{"range reversed", "vram: {min: 40, max: 80}", "vram: {min: 80, max: 40}", "exceeds max"},
		{"range above pool", "vram: {min: 40, max: 80}", "vram: {min: 40, max: 100}", "exceeds total"},
		{"range without resize", "    resize:\n      vram:\n        resizeCmd: \"resize --old ${OLD_CAPACITY} --new ${NEW_CAPACITY} --port ${PORT} --model ${MODEL_ID} --flag ${flag}\"\n      ram:\n        growCmd: \"grow ${OLD_CAPACITY} ${NEW_CAPACITY}\"\n        shrinkCmd: \"shrink ${OLD_CAPACITY} ${NEW_CAPACITY}\"\n", "", "requires a resize."},
		{"resize unknown pool", "      ram:\n        growCmd: \"grow ${OLD_CAPACITY} ${NEW_CAPACITY}\"\n        shrinkCmd: \"shrink ${OLD_CAPACITY} ${NEW_CAPACITY}\"", "      typo:\n        growCmd: \"grow\"\n        shrinkCmd: \"shrink\"", "has no matching capacities"},
		{"resize fixed capacity", "      ram: {min: 1, max: 2}", "      ram: 2", "requires a capacities.ram range with min < max"},
		{"resize both forms", "        resizeCmd: \"resize --old ${OLD_CAPACITY} --new ${NEW_CAPACITY} --port ${PORT} --model ${MODEL_ID} --flag ${flag}\"", "        resizeCmd: \"resize\"\n        growCmd: \"grow\"\n        shrinkCmd: \"shrink\"", "must set either resizeCmd or growCmd and shrinkCmd"},
		{"resize grow only", "        growCmd: \"grow ${OLD_CAPACITY} ${NEW_CAPACITY}\"\n        shrinkCmd: \"shrink ${OLD_CAPACITY} ${NEW_CAPACITY}\"", "        growCmd: \"grow ${OLD_CAPACITY} ${NEW_CAPACITY}\"", "must set resizeCmd or both growCmd and shrinkCmd"},
		{"resize unknown setting", "        growCmd: \"grow ${OLD_CAPACITY} ${NEW_CAPACITY}\"", "        resizeCommand: \"grow\"", "unknown resize setting"},
		{"resize non-string", "        growCmd: \"grow ${OLD_CAPACITY} ${NEW_CAPACITY}\"", "        growCmd: 42", "must be a string"},
		{"resize unknown macro", "        resizeCmd: \"resize --old ${OLD_CAPACITY} --new ${NEW_CAPACITY} --port ${PORT} --model ${MODEL_ID} --flag ${flag}\"", "        resizeCmd: \"resize ${UNKNOWN}\"", "unknown macro '${UNKNOWN}'"},
		{"global contentionTTL negative", "contentionTTL: 30", "contentionTTL: -1", "contentionTTL must be >= 0"},
		{"global contentionTTL fraction", "contentionTTL: 30", "contentionTTL: 1.5", "contentionTTL"},
		{"model contentionTTL negative", "    contentionTTL: 0", "    contentionTTL: -1", "contentionTTL must be a nonnegative integer"},
		{"model contentionTTL fraction", "    contentionTTL: 0", "    contentionTTL: 1.5", "contentionTTL must be an integer"},
		{"reserved macro OLD_CAPACITY", "macros:\n      flag: tuned", "macros:\n      OLD_CAPACITY: 1\n      flag: tuned", "reserved"},
		{"reserved macro NEW_CAPACITY", "macros:\n      flag: tuned", "macros:\n      NEW_CAPACITY: 1\n      flag: tuned", "reserved"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := LoadConfigFromReader(strings.NewReader(strings.Replace(resizableModels+resizableRouting, tc.from, tc.to, 1)))
			require.ErrorContains(t, err, tc.want)
		})
	}
}

// TestConfig_CapacityValidation covers malformed, impossible, and overflowing
// requirements and conflicts with legacy routing configuration.
func TestConfig_CapacityValidation(t *testing.T) {
	for _, tc := range []struct{ name, from, to, want string }{
		{"zero total", "ram: 10", "ram: 0", "total must be a positive integer"},
		{"negative total", "ram: 10", "ram: -1", "total must be a positive integer"},
		{"missing pools", "pools: {ram: 10, gpu0: 8}", "{}", "at least one resource limit"},
		{"empty pools", "pools: {ram: 10, gpu0: 8}", "pools: {}", "at least one resource limit"},
		{"null pools", "pools: {ram: 10, gpu0: 8}", "pools: null", "must be a mapping"},
		{"array pools", "pools: {ram: 10, gpu0: 8}", "pools: [{name: ram, total: 10}]", "must be a mapping"},
		{"blank pool name", "ram: 10", "' ': 10", "nonempty strings"},
		{"numeric pool name", "ram: 10", "42: 10", "nonempty strings"},
		{"fraction total", "ram: 10", "ram: 10.5", "must be an integer"},
		{"nonfinite total", "ram: 10", "ram: .inf", "must be an integer"},
		{"overflow total", "ram: 10", "ram: 9223372036854775808", "cannot unmarshal"},
		{"duplicate pool", "gpu0: 8", "ram: 8", "already defined"},
		{"negative usage", "ram: 4", "ram: -1", "must be a nonnegative integer"},
		{"fraction usage", "ram: 4", "ram: 4.5", "must be an integer"},
		{"quoted usage", "ram: 4", "ram: '4'", "must be an integer"},
		{"null usage", "ram: 4", "ram: null", "must be an integer"},
		{"overflow usage", "ram: 4", "ram: 9223372036854775808", "cannot unmarshal"},
		{"oversized model", "ram: 4", "ram: 11", "exceeds total"},
		{"unknown pool", "ram: 4", "typo: 4", "unknown capacity pool"},
		{"unknown zero pool", "ram: 4", "typo: 0", "unknown capacity pool"},
		{"blank requirement", "ram: 4", "' ': 4", "nonempty strings"},
		{"numeric requirement", "ram: 4", "42: 4", "nonempty strings"},
		{"duplicate requirement", "ram: 4, gpu0: 2", "ram: 4, ram: 2", "already defined"},
		{"null capacities", "capacities: {ram: 4, gpu0: 2}", "capacities: null", "must be a mapping"},
		{"array capacities", "capacities: {ram: 4, gpu0: 2}", "capacities: [4]", "must be a mapping"},
		{"negative cost", "evict_cost: 1\n", "evict_cost: -1\n", "must be a nonnegative integer"},
		{"fraction cost", "evict_cost: 1\n", "evict_cost: 1.5\n", "must be an integer"},
		{"quoted cost", "evict_cost: 1\n", "evict_cost: '1'\n", "must be an integer"},
		{"null cost", "evict_cost: 1\n", "evict_cost: null\n", "must be an integer"},
		{"overflow cost", "evict_cost: 1\n", "evict_cost: 9223372036854775808\n", "cannot unmarshal"},
		{"unknown router setting", "pools: {ram: 10, gpu0: 8}", "total: 10", "unknown capacity setting"},
		{"unknown router", "use: capacity", "use: resource", "unknown router"},
		{"no settings", "    settings:\n      capacity:\n        pools: {ram: 10, gpu0: 8}\n", "", "capacity configuration is required"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := LoadConfigFromReader(strings.NewReader(strings.Replace(capacityModels+capacityRouting, tc.from, tc.to, 1)))
			require.ErrorContains(t, err, tc.want)
		})
	}
	for _, legacy := range []string{"groups: {g: {members: [a]}}", "matrix: {sets: {s: a}}"} {
		_, err := LoadConfigFromReader(strings.NewReader(capacityModels + capacityRouting + legacy))
		require.ErrorContains(t, err, "legacy top-level")
	}
	_, err := LoadConfigFromReader(strings.NewReader(capacityModels + capacityRouting + "groups: {}"))
	require.ErrorContains(t, err, "legacy top-level")
	err = ValidateCapacity(&CapacityConfig{Pools: map[string]int64{"ram": math.MaxInt64}}, map[string]ModelConfig{
		"a": {Capacities: map[string]CapacitySpec{"ram": {Min: math.MaxInt64, Max: math.MaxInt64}}},
		"b": {Capacities: map[string]CapacitySpec{"ram": {Min: 1, Max: 1}}},
	})
	require.ErrorContains(t, err, "sum of capacities")
	_, err = LoadConfigFromReader(strings.NewReader(strings.Replace(capacityModels, "evict_cost: 1\n", "evict_cost: 9223372036854775807\n", 1) + capacityRouting))
	require.ErrorContains(t, err, "sum of evict_cost")
}

// TestConfig_CapacityConfigSources checks pool merging across configuration
// files and rejects duplicate pool identities even when their limits agree.
func TestConfig_CapacityConfigSources(t *testing.T) {
	dir := t.TempDir()
	writeYAML(t, dir, "models.yaml", capacityModels)
	writeYAML(t, dir, "routing.yaml", capacityRouting)
	cfg, err := LoadConfigSources("", dir)
	require.NoError(t, err)
	require.Equal(t, "capacity", cfg.Routing.Router.Use)
	// Pools can be declared in separate files, but duplicate identities fail
	// even when their limits agree.
	writeYAML(t, dir, "extra.yaml", strings.Replace(capacityRouting, "{ram: 10, gpu0: 8}", "{gpu1: 16}", 1))
	cfg, err = LoadConfigSources("", dir)
	require.NoError(t, err)
	require.Equal(t, int64(16), cfg.Routing.Router.Settings.Capacity.Pools["gpu1"])
	writeYAML(t, dir, "duplicate.yaml", capacityRouting)
	_, err = LoadConfigSources("", dir)
	require.ErrorContains(t, err, `duplicate pools`)
}

// TestConfig_CapacitySpillover checks coexistence against each resource pool,
// treating undeclared model requirements as zero usage.
func TestConfig_CapacitySpillover(t *testing.T) {
	for _, pool := range []string{"ram", "gpu0"} {
		for _, total := range []int{9, 10} {
			t.Run(fmt.Sprintf("%s/%d", pool, total), func(t *testing.T) {
				models := strings.ReplaceAll(capacityModels, "{ram: 4, gpu0: 2}", "{"+pool+": 4}")
				models = strings.ReplaceAll(models, "{ram: 6}", "{"+pool+": 6}")
				routing := strings.Replace(capacityRouting, "{ram: 10, gpu0: 8}", fmt.Sprintf("{%s: %d}", pool, total), 1)
				input := models + routing + "selectors:\n  spill:\n    strategy: spillover\n    targets: [a, b]\n"
				_, err := LoadConfigFromReader(strings.NewReader(input))
				if total == 10 {
					require.NoError(t, err)
				} else {
					require.ErrorContains(t, err, "spillover targets exceed capacity")
				}
			})
		}
	}
	input := strings.Replace(capacityModels, "    capacities: {ram: 4, gpu0: 2}\n", "", 1) + capacityRouting + "selectors:\n  spill:\n    strategy: spillover\n    targets: [a, b]\n"
	_, err := LoadConfigFromReader(strings.NewReader(input))
	require.NoError(t, err, "undeclared requirements consume zero")
}

// TestConfig_CapacitySchema checks schema constraints and verifies valid
// examples also load, including configurations with inactive router settings.
func TestConfig_CapacitySchema(t *testing.T) {
	data, err := os.ReadFile("../../docs/config-schema.json")
	require.NoError(t, err)
	var schema jsonschema.Schema
	require.NoError(t, json.Unmarshal(data, &schema))
	resolved, err := schema.Resolve(&jsonschema.ResolveOptions{BaseURI: "https://github.com/mostlygeek/llama-swap/"})
	require.NoError(t, err)
	for _, tc := range []struct {
		name, input string
		valid       bool
	}{
		{"valid", capacityModels + capacityRouting, true},
		{"missing pools", capacityModels + strings.Replace(capacityRouting, "pools: {ram: 10, gpu0: 8}", "{}", 1), false},
		{"empty pools", capacityModels + strings.Replace(capacityRouting, "{ram: 10, gpu0: 8}", "{}", 1), false},
		{"zero total", capacityModels + strings.Replace(capacityRouting, "ram: 10", "ram: 0", 1), false},
		{"blank name", capacityModels + strings.Replace(capacityRouting, "ram: 10", "' ': 10", 1), false},
		{"fraction usage", strings.Replace(capacityModels, "ram: 4", "ram: 4.5", 1) + capacityRouting, false},
		{"negative usage", strings.Replace(capacityModels, "ram: 4", "ram: -4", 1) + capacityRouting, false},
		{"negative cost", strings.Replace(capacityModels, "evict_cost: 1\n", "evict_cost: -1\n", 1) + capacityRouting, false},
		{"zero cost", strings.Replace(capacityModels, "evict_cost: 1\n", "evict_cost: 0\n", 1) + capacityRouting, true},
		{"empty requirements", strings.Replace(capacityModels, "{ram: 4, gpu0: 2}", "{}", 1) + capacityRouting, true},
		{"missing requirements", strings.Replace(capacityModels, "    capacities: {ram: 4, gpu0: 2}\n", "", 1) + capacityRouting, true},
		{"default cost", strings.Replace(capacityModels, "    evict_cost: 1\n", "", 1) + capacityRouting, true},
		{"missing capacity settings", capacityModels + "routing: {router: {use: capacity}}", false},
		{"inactive capacity", capacityModels + strings.Replace(capacityRouting, "use: capacity", "use: group", 1), true},
		{"implicit group", capacityModels + strings.Replace(capacityRouting, "    use: capacity\n", "", 1), true},
		{"inactive matrix", capacityModels + strings.Replace(capacityRouting, "    settings:\n", "    settings:\n      matrix: {vars: {a: a}, sets: {s: a}}\n", 1), true},
		{"inactive groups", capacityModels + strings.Replace(capacityRouting, "    settings:\n", "    settings:\n      groups: {}\n", 1), true},
		{"matrix with inactive capacity", capacityModels + strings.Replace(strings.Replace(capacityRouting, "use: capacity", "use: matrix", 1), "    settings:\n", "    settings:\n      matrix: {vars: {a: a}, sets: {s: 'a & b'}}\n", 1), true},
		{"legacy groups", capacityModels + capacityRouting + "groups: {}", false},
		{"legacy matrix", capacityModels + capacityRouting + "matrix: {vars: {a: a}, sets: {s: a}}", false},
		{"default group", capacityModels, true},
		{"legacy group", capacityModels + "groups: {g: {members: [a,b]}}", true},
		{"legacy matrix compatible", capacityModels + "matrix: {vars: {a: a}, sets: {s: a}}", true},
		{"inactive matrix compatible", capacityModels + "routing: {router: {use: group, settings: {groups: {}, matrix: {vars: {a: a}, sets: {s: a}}}}}", true},
		{"ranged capacity", strings.Replace(capacityModels, "capacities: {ram: 4, gpu0: 2}", "capacities: {ram: {min: 4, max: 4}, gpu0: 2}", 1) + capacityRouting, true},
		{"ranged capacity with resize", strings.Replace(capacityModels, "    capacities: {ram: 4, gpu0: 2}\n", "    capacities: {ram: {min: 2, max: 4}, gpu0: 2}\n    resize:\n      ram:\n        resizeCmd: \"resize ${OLD_CAPACITY} ${NEW_CAPACITY}\"\n", 1) + capacityRouting, true},
		{"ranged capacity missing max", strings.Replace(capacityModels, "capacities: {ram: 4, gpu0: 2}", "capacities: {ram: {min: 2}, gpu0: 2}", 1) + capacityRouting, false},
		{"resize both forms schema", strings.Replace(capacityModels, "    capacities: {ram: 4, gpu0: 2}\n", "    capacities: {ram: {min: 2, max: 4}, gpu0: 2}\n    resize:\n      ram:\n        resizeCmd: \"resize\"\n        growCmd: \"grow\"\n        shrinkCmd: \"shrink\"\n", 1) + capacityRouting, false},
		{"contentionTTL", capacityModels + capacityRouting + "contentionTTL: 5\n", true},
		{"negative contentionTTL", capacityModels + capacityRouting + "contentionTTL: -1\n", false},
		{"model contentionTTL", strings.Replace(capacityModels, "    evict_cost: 1\n", "    evict_cost: 1\n    contentionTTL: 0\n", 1) + capacityRouting, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var instance any
			require.NoError(t, yaml.Unmarshal([]byte(tc.input), &instance))
			data, err := json.Marshal(instance)
			require.NoError(t, err)
			require.NoError(t, json.Unmarshal(data, &instance))
			err = resolved.Validate(instance)
			if tc.valid {
				require.NoError(t, err)
				_, err = LoadConfigFromReader(strings.NewReader(tc.input))
				require.NoError(t, err, "schema and config loader must both accept the example")
			} else {
				require.Error(t, err)
			}
		})
	}
}

// TestConfig_CapacityGuideExamples keeps the routing guide's YAML examples
// compatible with the loader on both Unix and Windows checkouts.
func TestConfig_CapacityGuideExamples(t *testing.T) {
	data, err := os.ReadFile("../../docs/kb/guides/routing/groups-and-matrix.md")
	require.NoError(t, err)
	_, section, found := strings.Cut(strings.ReplaceAll(string(data), "\r\n", "\n"), "## `capacity`")
	require.True(t, found)
	section = strings.SplitN(section, "## Which one?", 2)[0]
	examples := strings.Split(section, "```yaml\n")[1:]
	require.NotEmpty(t, examples)
	for _, example := range examples {
		input := strings.SplitN(example, "```", 2)[0]
		cfg, err := LoadConfigFromReader(strings.NewReader(input))
		require.NoError(t, err)
		require.Equal(t, "capacity", cfg.Routing.Router.Use)
	}
}
