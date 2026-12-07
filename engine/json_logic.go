package main

import (
	"encoding/json"
	"errors"
	"fmt"

	"github.com/diegoholiveira/jsonlogic/v3"
)

const (
	jsonLogicMaxRuleDepth = 32
	jsonLogicValueBudget  = 16 << 20
	jsonLogicArrayBudget  = 4 << 20
)

type jsonLogicBudget struct {
	nodes      int
	collection bool
}

func (b *jsonLogicBudget) inspect(rule any, depth int, inCollection bool) error {
	if depth > jsonLogicMaxRuleDepth {
		return errors.New("a regra JSONLogic excede o limite de profundidade")
	}
	b.nodes++
	switch value := rule.(type) {
	case Object:
		// Objects with more than one key are literal values in JSONLogic.
		if len(value) != 1 {
			return nil
		}
		for operator, arguments := range value {
			switch operator {
			case "log", "reduce":
				return fmt.Errorf("operador JSONLogic indisponível nesta etapa: %s", operator)
			case "map", "filter", "all", "some", "none":
				if inCollection {
					return errors.New("a regra JSONLogic não aceita iterações de coleção aninhadas")
				}
				inCollection, b.collection = true, true
			}
			return b.inspect(arguments, depth+1, inCollection)
		}
	case []any:
		for _, item := range value {
			if err := b.inspect(item, depth+1, inCollection); err != nil {
				return err
			}
		}
	}
	return nil
}

func validateJSONLogicRule(input Object) (json.RawMessage, jsonLogicBudget, error) {
	rule, exists := input["rule"]
	if !exists {
		return nil, jsonLogicBudget{}, errors.New("informe input.rule para a etapa JSONLogic")
	}
	raw, err := json.Marshal(rule)
	if err != nil {
		return nil, jsonLogicBudget{}, err
	}
	budget, err := prepareJSONLogic(raw)
	return raw, budget, err
}

func prepareJSONLogic(raw json.RawMessage) (jsonLogicBudget, error) {
	var budget jsonLogicBudget
	if len(raw) == 0 {
		return budget, errors.New("informe uma regra JSONLogic")
	}
	if len(raw) > expressionLimit {
		return budget, errors.New("a regra JSONLogic excede 8 KiB")
	}
	var decoded any
	if err := json.Unmarshal(raw, &decoded); err != nil {
		return budget, err
	}
	if err := budget.inspect(decoded, 0, false); err != nil {
		return budget, err
	}
	if !jsonlogic.ValidateJsonLogic(decoded) {
		return budget, errors.New("regra JSONLogic inválida ou com operador desconhecido")
	}
	return budget, nil
}

func transformJSONLogic(input Object) (Object, error) {
	rule, budget, err := validateJSONLogicRule(input)
	if err != nil {
		return nil, err
	}
	result, err := evaluateJSONLogic(rule, budget, input["data"])
	if err != nil {
		return nil, err
	}
	var value any
	if err := json.Unmarshal(result, &value); err != nil {
		return nil, err
	}
	return Object{"result": value}, nil
}

func evaluateJSONLogic(rule json.RawMessage, budget jsonLogicBudget, input any) (json.RawMessage, error) {
	data, err := json.Marshal(input)
	if err != nil {
		return nil, err
	}
	limit := jsonLogicValueBudget
	if budget.collection {
		limit = jsonLogicArrayBudget
	}
	if len(data) > dataLimit || (len(data)+len(rule))*budget.nodes > limit {
		return nil, errors.New("a entrada ou o custo estimado da regra JSONLogic excede o limite")
	}
	result, err := jsonlogic.ApplyRaw(rule, data)
	if err != nil {
		return nil, err
	}
	if len(result) > dataLimit {
		return nil, errors.New("a saída da etapa JSONLogic excede 1 MiB")
	}
	return result, nil
}
