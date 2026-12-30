package config

import (
	"fmt"
	"math"
	"strings"

	"gopkg.in/yaml.v3"
)

// CapacitySpec declares a model's resource use in one pool. Min is the
// guaranteed baseline when the model is loaded and Max is the ceiling it may
// grow to. A scalar capacity sets both to the same fixed value.
type CapacitySpec struct {
	Min int64
	Max int64
}

// UnmarshalYAML accepts either a nonnegative integer (fixed capacity) or a
// {min, max} mapping (resizable capacity).
func (c *CapacitySpec) UnmarshalYAML(node *yaml.Node) error {
	switch node.Kind {
	case yaml.ScalarNode:
		if node.Tag != "!!int" {
			return fmt.Errorf("must be an integer or a {min, max} mapping")
		}
		var value int64
		if err := node.Decode(&value); err != nil {
			return err
		}
		c.Min, c.Max = value, value
		return nil
	case yaml.MappingNode:
		var min, max int64
		var haveMin, haveMax bool
		for i := 0; i+1 < len(node.Content); i += 2 {
			key, value := node.Content[i], node.Content[i+1]
			if key.Tag != "!!str" {
				return fmt.Errorf("capacity range keys must be min and max")
			}
			switch key.Value {
			case "min":
				if haveMin {
					return fmt.Errorf("capacity range sets min more than once")
				}
				if value.Tag != "!!int" {
					return fmt.Errorf("capacity range min must be an integer")
				}
				if err := value.Decode(&min); err != nil {
					return err
				}
				haveMin = true
			case "max":
				if haveMax {
					return fmt.Errorf("capacity range sets max more than once")
				}
				if value.Tag != "!!int" {
					return fmt.Errorf("capacity range max must be an integer")
				}
				if err := value.Decode(&max); err != nil {
					return err
				}
				haveMax = true
			default:
				return fmt.Errorf("unknown capacity range setting %q", key.Value)
			}
		}
		if !haveMin || !haveMax {
			return fmt.Errorf("capacity range must set both min and max")
		}
		c.Min, c.Max = min, max
		return nil
	default:
		return fmt.Errorf("must be an integer or a {min, max} mapping")
	}
}

// MarshalYAML renders a fixed capacity as a scalar and a range as an object so
// rendered configuration keeps the shape the operator wrote.
func (c CapacitySpec) MarshalYAML() (any, error) {
	if c.Min == c.Max {
		return c.Min, nil
	}
	return struct {
		Min int64 `yaml:"min"`
		Max int64 `yaml:"max"`
	}{Min: c.Min, Max: c.Max}, nil
}

// ResizeConfig holds the commands used to apply a capacity change. A single
// ResizeCmd handles both directions; otherwise GrowCmd and ShrinkCmd are
// paired. ${OLD_CAPACITY} and ${NEW_CAPACITY} expand at execution time.
type ResizeConfig struct {
	ResizeCmd string `yaml:"resizeCmd"`
	GrowCmd   string `yaml:"growCmd"`
	ShrinkCmd string `yaml:"shrinkCmd"`
}

// UnmarshalYAML rejects unknown resize properties and non-string commands.
func (r *ResizeConfig) UnmarshalYAML(node *yaml.Node) error {
	if node.Kind != yaml.MappingNode {
		return fmt.Errorf("resize command must be a mapping")
	}
	for i := 0; i+1 < len(node.Content); i += 2 {
		key, value := node.Content[i], node.Content[i+1]
		if key.Tag != "!!str" {
			return fmt.Errorf("resize command keys must be strings")
		}
		switch key.Value {
		case "resizeCmd", "growCmd", "shrinkCmd":
			if value.Tag != "!!str" {
				return fmt.Errorf("resize %s must be a string", key.Value)
			}
		default:
			return fmt.Errorf("unknown resize setting %q", key.Value)
		}
	}
	type rawResizeConfig ResizeConfig
	var raw rawResizeConfig
	if err := node.Decode(&raw); err != nil {
		return err
	}
	*r = ResizeConfig(raw)
	return nil
}

// CapacityConfig declares independent resource limits in operator-chosen units.
// Each model uses the same units as the pools it references.
type CapacityConfig struct {
	Pools map[string]int64 `yaml:"pools"`
}

// UnmarshalYAML accepts only a pools mapping with integer resource limits.
func (c *CapacityConfig) UnmarshalYAML(node *yaml.Node) error {
	if node.Kind != yaml.MappingNode {
		return fmt.Errorf("capacity must be a mapping")
	}
	for i := 0; i < len(node.Content); i += 2 {
		if key := node.Content[i].Value; key != "pools" {
			return fmt.Errorf("unknown capacity setting %q", key)
		}
		if err := validateCapacityMap(node.Content[i+1], "capacity.pools"); err != nil {
			return err
		}
	}
	type rawCapacity CapacityConfig
	return node.Decode((*rawCapacity)(c))
}

// validateCapacityMap checks pool names and integer YAML tags before decoding
// so yaml.v3 cannot silently truncate fractional resource values.
func validateCapacityMap(node *yaml.Node, path string) error {
	if node.Kind != yaml.MappingNode {
		return fmt.Errorf("%s must be a mapping", path)
	}
	for i := 0; i < len(node.Content); i += 2 {
		key, value := node.Content[i], node.Content[i+1]
		if key.Tag != "!!str" || strings.TrimSpace(key.Value) == "" {
			return fmt.Errorf("%s pool names must be nonempty strings", path)
		}
		if value.Tag != "!!int" {
			return fmt.Errorf("%s.%s must be an integer", path, key.Value)
		}
	}
	return nil
}

// validateModelCapacities checks the shape of a model's capacities mapping
// before decoding so yaml.v3 cannot silently truncate fractional values.
func validateModelCapacities(node *yaml.Node) error {
	if node.Kind != yaml.MappingNode {
		return fmt.Errorf("capacities must be a mapping")
	}
	for i := 0; i+1 < len(node.Content); i += 2 {
		key, value := node.Content[i], node.Content[i+1]
		if key.Tag != "!!str" || strings.TrimSpace(key.Value) == "" {
			return fmt.Errorf("capacities pool names must be nonempty strings")
		}
		path := "capacities." + key.Value
		switch value.Kind {
		case yaml.ScalarNode:
			if value.Tag != "!!int" {
				return fmt.Errorf("%s must be an integer or a {min, max} mapping", path)
			}
		case yaml.MappingNode:
			haveMin, haveMax := false, false
			for j := 0; j+1 < len(value.Content); j += 2 {
				rkey, rvalue := value.Content[j], value.Content[j+1]
				if rkey.Tag != "!!str" {
					return fmt.Errorf("%s range keys must be min and max", path)
				}
				switch rkey.Value {
				case "min":
					if haveMin {
						return fmt.Errorf("%s sets min more than once", path)
					}
					if rvalue.Tag != "!!int" {
						return fmt.Errorf("%s.min must be an integer", path)
					}
					haveMin = true
				case "max":
					if haveMax {
						return fmt.Errorf("%s sets max more than once", path)
					}
					if rvalue.Tag != "!!int" {
						return fmt.Errorf("%s.max must be an integer", path)
					}
					haveMax = true
				default:
					return fmt.Errorf("unknown capacity setting %q", rkey.Value)
				}
			}
			if !haveMin || !haveMax {
				return fmt.Errorf("%s range must set both min and max", path)
			}
		default:
			return fmt.Errorf("%s must be an integer or a {min, max} mapping", path)
		}
	}
	return nil
}

// validateModelResize checks resize mapping keys before decoding; command
// shape is checked once typed values are available.
func validateModelResize(node *yaml.Node) error {
	if node.Kind != yaml.MappingNode {
		return fmt.Errorf("resize must be a mapping")
	}
	for i := 0; i+1 < len(node.Content); i += 2 {
		key := node.Content[i]
		if key.Tag != "!!str" || strings.TrimSpace(key.Value) == "" {
			return fmt.Errorf("resize pool names must be nonempty strings")
		}
	}
	return nil
}

// validateModelCapacity rejects invalid usage, costs, resize commands, and
// contention settings independently of the selected router; pool references
// are checked when capacity routing is active.
func validateModelCapacity(model ModelConfig) error {
	if model.EvictCost < 0 {
		return fmt.Errorf("evict_cost must be a nonnegative integer")
	}
	if model.ContentionTTL < 0 {
		return fmt.Errorf("contentionTTL must be a nonnegative integer")
	}
	for pool, spec := range model.Capacities {
		if strings.TrimSpace(pool) == "" {
			return fmt.Errorf("capacities pool names must be nonempty strings")
		}
		if spec.Min < 0 || spec.Max < 0 {
			return fmt.Errorf("capacities.%s must be a nonnegative integer", pool)
		}
		if spec.Min > spec.Max {
			return fmt.Errorf("capacities.%s min (%d) exceeds max (%d)", pool, spec.Min, spec.Max)
		}
	}
	for pool, resize := range model.Resize {
		if strings.TrimSpace(pool) == "" {
			return fmt.Errorf("resize pool names must be nonempty strings")
		}
		spec, ok := model.Capacities[pool]
		if !ok {
			return fmt.Errorf("resize.%s has no matching capacities.%s entry", pool, pool)
		}
		if spec.Min == spec.Max {
			return fmt.Errorf("resize.%s requires a capacities.%s range with min < max", pool, pool)
		}
		hasResize := strings.TrimSpace(resize.ResizeCmd) != ""
		hasGrow := strings.TrimSpace(resize.GrowCmd) != ""
		hasShrink := strings.TrimSpace(resize.ShrinkCmd) != ""
		switch {
		case hasResize && (hasGrow || hasShrink):
			return fmt.Errorf("resize.%s must set either resizeCmd or growCmd and shrinkCmd", pool)
		case hasResize:
		case hasGrow && hasShrink:
		default:
			return fmt.Errorf("resize.%s must set resizeCmd or both growCmd and shrinkCmd", pool)
		}
	}
	for pool, spec := range model.Capacities {
		if spec.Min == spec.Max {
			continue
		}
		if _, ok := model.Resize[pool]; !ok {
			return fmt.Errorf("capacities.%s range requires a resize.%s command", pool, pool)
		}
	}
	return nil
}

// ValidateCapacity rejects impossible requirements and bounds all arithmetic
// used by the planner. Omitted capacities consume zero resources.
func ValidateCapacity(c *CapacityConfig, models map[string]ModelConfig) error {
	if c == nil {
		return fmt.Errorf("capacity configuration is required")
	}
	if len(c.Pools) == 0 {
		return fmt.Errorf("pools must contain at least one resource limit")
	}
	for pool, total := range c.Pools {
		if strings.TrimSpace(pool) == "" {
			return fmt.Errorf("pool names must be nonempty strings")
		}
		if total <= 0 {
			return fmt.Errorf("pool %q total must be a positive integer", pool)
		}
	}
	sums := make(map[string]int64, len(c.Pools))
	var cost int64
	for id, model := range models {
		if err := validateModelCapacity(model); err != nil {
			return fmt.Errorf("model %q: %w", id, err)
		}
		for pool, spec := range model.Capacities {
			total, ok := c.Pools[pool]
			if !ok {
				return fmt.Errorf("model %q: unknown capacity pool %q", id, pool)
			}
			if spec.Max > total {
				return fmt.Errorf("model %q: usage (%d) exceeds total (%d) for pool %q", id, spec.Max, total, pool)
			}
			if spec.Max > math.MaxInt64-sums[pool] {
				return fmt.Errorf("sum of capacities exceeds int64 range for pool %q", pool)
			}
			sums[pool] += spec.Max
		}
		if model.EvictCost > math.MaxInt64-cost {
			return fmt.Errorf("sum of evict_cost exceeds int64 range")
		}
		cost += model.EvictCost
	}
	return nil
}
