package main

import (
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"sort"
	"strconv"
	"sync"

	"github.com/santhosh-tekuri/jsonschema/v6"
)

type SchemaSpec struct {
	Name        string `json:"name,omitempty"`
	Version     int    `json:"version,omitempty"`
	Type        string `json:"type,omitempty"`
	Document    any    `json:"schema,omitempty"`
	ExternalRef string `json:"externalRef,omitempty"`
}

type noSchemaFetch struct{}

func (noSchemaFetch) Load(url string) (any, error) {
	return nil, fmt.Errorf("referência externa de schema não autorizada: %s", url)
}

var schemaCache = struct {
	sync.Mutex
	compiled map[string]*jsonschema.Schema
}{compiled: map[string]*jsonschema.Schema{}}

func compileSchema(document any) (*jsonschema.Schema, error) {
	if stringDocument, ok := document.(string); ok {
		if err := json.Unmarshal([]byte(stringDocument), &document); err != nil {
			return nil, err
		}
	}
	switch document.(type) {
	case bool, Object:
	default:
		return nil, errors.New("schema JSON precisa ser um objeto ou booleano")
	}
	key := fingerprint(document)
	schemaCache.Lock()
	if compiled := schemaCache.compiled[key]; compiled != nil {
		schemaCache.Unlock()
		return compiled, nil
	}
	schemaCache.Unlock()
	compiler := jsonschema.NewCompiler()
	compiler.UseLoader(noSchemaFetch{})
	compiler.AssertFormat()
	const resource = "https://batuta.invalid/schema"
	if err := compiler.AddResource(resource, document); err != nil {
		return nil, err
	}
	compiled, err := compiler.Compile(resource)
	if err != nil {
		return nil, err
	}
	schemaCache.Lock()
	if len(schemaCache.compiled) >= 256 {
		clear(schemaCache.compiled)
	}
	schemaCache.compiled[key] = compiled
	schemaCache.Unlock()
	return compiled, nil
}

func schemaViolation(schema *SchemaSpec, payload Object) error {
	if schema == nil {
		return nil
	}
	compiled, err := compileSchema(schema.Document)
	if err != nil {
		return fmt.Errorf("schema %s: %w", schema.Name, err)
	}
	if payload == nil {
		payload = Object{}
	}
	if err = compiled.Validate(payload); err != nil {
		return fmt.Errorf("payload não atende ao schema %s: %w", schema.Name, err)
	}
	return nil
}

func (s *State) pickSchema(name string, version int) (SchemaSpec, bool) {
	versions := s.Schemas[name]
	if version > 0 {
		selected, ok := versions[version]
		return selected, ok
	}
	var latest SchemaSpec
	for n, value := range versions {
		if n > latest.Version {
			latest = value
		}
	}
	return latest, latest.Version > 0
}

func (s *State) pinSchema(ref *SchemaSpec) (*SchemaSpec, error) {
	if ref == nil {
		return nil, nil
	}
	value := *ref
	if value.Document == nil {
		var found bool
		value, found = s.pickSchema(ref.Name, ref.Version)
		if !found {
			return nil, fmt.Errorf("schema %q não encontrado no registro", ref.Name)
		}
	}
	if value.Type != "" && value.Type != "JSON" {
		return nil, fmt.Errorf("schema %q não é JSON", value.Name)
	}
	if value.ExternalRef != "" {
		return nil, fmt.Errorf("schema externo %q precisa ser cadastrado com seu documento JSON", value.ExternalRef)
	}
	if _, err := compileSchema(value.Document); err != nil {
		return nil, fmt.Errorf("schema %q: %w", value.Name, err)
	}
	value.Type = "JSON"
	return &value, nil
}

func (s *State) pinDefinition(d *Definition) error {
	if d.EnforceSchema != nil && !*d.EnforceSchema {
		d.InputSchema, d.OutputSchema = nil, nil
	} else if err := s.pinPair(&d.InputSchema, &d.OutputSchema); err != nil {
		return err
	}
	return s.pinStepSchemas(d.Steps, d.Environment)
}

func (s *State) pinPair(input, output **SchemaSpec) error {
	var err error
	if *input, err = s.pinSchema(*input); err != nil {
		return err
	}
	*output, err = s.pinSchema(*output)
	return err
}

func (s *State) pinStepSchemas(steps []Step, environment string) error {
	for i := range steps {
		step := &steps[i]
		if step.Extension != nil {
			if err := s.validateExtension(*step, environment); err != nil {
				return fmt.Errorf("%s: %w", step.ID, err)
			}
		}
		if err := s.pinPair(&step.InputSchema, &step.OutputSchema); err != nil {
			return fmt.Errorf("%s: %w", step.ID, err)
		}
		if step.Loop != nil {
			if err := s.pinStepSchemas(step.Loop.Body, environment); err != nil {
				return err
			}
		}
	}
	return nil
}

func (a *api) schemas(w http.ResponseWriter, r *http.Request) error {
	return a.show(w, func(s *State) any {
		list := []SchemaSpec{}
		for _, versions := range s.Schemas {
			for _, schema := range versions {
				list = append(list, schema)
			}
		}
		sort.Slice(list, func(i, j int) bool {
			if list[i].Name == list[j].Name {
				return list[i].Version > list[j].Version
			}
			return list[i].Name < list[j].Name
		})
		return list
	})
}

func (a *api) putSchema(w http.ResponseWriter, r *http.Request) error {
	var value SchemaSpec
	if err := decode(w, r, &value); err != nil {
		return err
	}
	if value.Version == 0 {
		value.Version = 1
	}
	if !validName.MatchString(value.Name) || value.Version < 1 {
		return problem(400, "nome ou versão do schema inválido")
	}
	if value.Type == "" {
		value.Type = "JSON"
	}
	if value.Type != "JSON" || value.Document == nil {
		return problem(400, "envie um documento JSON Schema")
	}
	if err := a.store.updateActive(func(s *State) error {
		spec, err := s.pinSchema(&value)
		if err != nil {
			return problem(400, err.Error())
		}
		if s.Schemas[value.Name] == nil {
			s.Schemas[value.Name] = map[int]SchemaSpec{}
		}
		if _, exists := s.Schemas[value.Name][value.Version]; exists {
			return problem(409, "versão do schema já publicada")
		}
		s.Schemas[value.Name][value.Version] = *spec
		s.audit(authenticatedPrincipal(r), "schema.publish", "schema", value.Name+"/"+strconv.Itoa(value.Version), "")
		return nil
	}); err != nil {
		return err
	}
	respond(w, 201, value)
	return nil
}

func (a *api) getSchema(w http.ResponseWriter, r *http.Request) error {
	v, err := optionalVersion(r)
	if parameter := r.PathValue("version"); parameter != "" {
		v, err = strconv.Atoi(parameter)
		if err != nil || v < 1 {
			return problem(400, "versão inválida")
		}
	}
	if err != nil {
		return err
	}
	return a.show(w, func(s *State) any {
		spec, ok := s.pickSchema(r.PathValue("name"), v)
		if !ok {
			return nil
		}
		return spec
	})
}
