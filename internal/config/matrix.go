package config

import (
	"fmt"
	"regexp"

	matrixdsl "github.com/mostlygeek/llama-swap/internal/matrix"
	"gopkg.in/yaml.v3"
)

var varKeyPattern = regexp.MustCompile(`^[a-zA-Z0-9.-]{1,32}$`)

// MatrixConfig represents the swap matrix configuration block.
type MatrixConfig struct {
	Var        map[string]string `yaml:"vars"`
	EvictCosts map[string]int    `yaml:"evict_costs"`
	Sets       OrderedSets       `yaml:"sets"`

	program *matrixdsl.Program
}

// SetEntry is a single named set with its DSL expression.
type SetEntry struct {
	Name string
	DSL  string
}

// OrderedSets preserves YAML definition order of sets (used for tie-breaking).
type OrderedSets []SetEntry

func (os *OrderedSets) UnmarshalYAML(value *yaml.Node) error {
	if value.Kind != yaml.MappingNode {
		return fmt.Errorf("sets must be a mapping")
	}

	entries := make([]SetEntry, 0, len(value.Content)/2)
	for i := 0; i < len(value.Content); i += 2 {
		keyNode := value.Content[i]
		valueNode := value.Content[i+1]

		var name string
		if err := keyNode.Decode(&name); err != nil {
			return fmt.Errorf("failed to decode set name: %w", err)
		}

		var dsl string
		if err := valueNode.Decode(&dsl); err != nil {
			return fmt.Errorf("failed to decode DSL for set %q: %w", name, err)
		}

		entries = append(entries, SetEntry{Name: name, DSL: dsl})
	}

	*os = entries
	return nil
}

// ValidateMatrix validates and compiles a matrix configuration.
//
// models are the local (router-owned) models and peerModels are the fully
// qualified names of models owned by peer boxes. Both are acceptable targets
// for vars, evict_costs, and set expressions: a peer model is a first-class
// matrix citizen so the standard eviction rules apply to it exactly as to a
// local model. When a peer model is evicted the router unloads it remotely.
func ValidateMatrix(matrix *MatrixConfig, models map[string]ModelConfig, peerModels map[string]bool) error {
	if len(matrix.Sets) == 0 {
		return fmt.Errorf("matrix must define at least one set")
	}

	// Validate var entries
	if matrix.Var != nil {
		for id, modelName := range matrix.Var {
			if !varKeyPattern.MatchString(id) {
				return fmt.Errorf("var key %q must contain only alphanumeric, '-' or '.' characters and be 1-32 characters long", id)
			}
			if !matrixModelExists(modelName, models, peerModels) {
				return fmt.Errorf("var key %q references unknown model %q", id, modelName)
			}
		}
	}

	// Validate evict_costs
	if matrix.EvictCosts != nil {
		for key, cost := range matrix.EvictCosts {
			if cost <= 0 {
				return fmt.Errorf("evict_cost for %q must be a positive integer, got %d", key, cost)
			}
			if _, ok := resolveMatrixModel(key, matrix.Var, models, peerModels); !ok {
				return fmt.Errorf("evict_costs: unknown var or model %q", key)
			}
		}
	}

	definitions := make([]matrixdsl.Definition, 0, len(matrix.Sets))
	for _, entry := range matrix.Sets {
		definitions = append(definitions, matrixdsl.Definition{
			Name: entry.Name,
			DSL:  entry.DSL,
		})
	}

	modelIDs := make([]string, 0, len(models)+len(peerModels))
	for modelID := range models {
		modelIDs = append(modelIDs, modelID)
	}
	for fqn := range peerModels {
		modelIDs = append(modelIDs, fqn)
	}
	program, err := matrixdsl.Compile(definitions, func(ident string) (string, bool) {
		return resolveMatrixModel(ident, matrix.Var, models, peerModels)
	}, modelIDs)
	if err != nil {
		return err
	}
	matrix.program = program
	return nil
}

func resolveMatrixModel(ident string, vars map[string]string, models map[string]ModelConfig, peerModels map[string]bool) (string, bool) {
	if modelName, ok := vars[ident]; ok {
		return modelName, true
	}
	if _, ok := models[ident]; ok {
		return ident, true
	}
	if peerModels[ident] {
		return ident, true
	}
	return "", false
}

// matrixModelExists reports whether name is a local model or a peer model FQN.
func matrixModelExists(name string, models map[string]ModelConfig, peerModels map[string]bool) bool {
	if _, ok := models[name]; ok {
		return true
	}
	return peerModels[name]
}

// PeerModelFQNSet builds the set of fully qualified peer model names from the
// peer dictionary. It is the "known models" set the matrix uses to accept peer
// models as vars / evict_costs / set members.
func PeerModelFQNSet(peers PeerDictionaryConfig) map[string]bool {
	set := make(map[string]bool)
	for id, peer := range peers {
		for _, model := range peer.Models {
			set[PeerModelFQN(id, model)] = true
		}
	}
	return set
}

// ResolvedEvictCosts returns a map of real model name -> evict cost,
// resolving var IDs. Models not listed default to 1.
func (m *MatrixConfig) ResolvedEvictCosts() map[string]int {
	costs := make(map[string]int)
	if m.EvictCosts == nil {
		return costs
	}
	for key, cost := range m.EvictCosts {
		// Resolve var ID if present
		if realName, ok := m.Var[key]; ok {
			costs[realName] = cost
		} else {
			costs[key] = cost
		}
	}
	return costs
}

// Program returns the immutable compiled matrix program.
func (m *MatrixConfig) Program() *matrixdsl.Program {
	return m.program
}
