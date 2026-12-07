package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/dop251/goja"
	"github.com/itchyny/gojq"
)

const expressionLimit = 8 << 10
const dataLimit = 1 << 20
const evaluationTimeout = 100 * time.Millisecond

// Each evaluation receives a fresh ECMAScript VM and a JSON copy of its argument.
func evaluateJS(script string, input Object) (any, error) {
	if len(script) == 0 || len(script) > expressionLimit {
		return nil, errors.New("expressão JavaScript vazia ou longa demais")
	}
	data, err := json.Marshal(input)
	if err != nil {
		return nil, err
	}
	if len(data) > dataLimit {
		return nil, errors.New("entrada da expressão excede 1 MiB")
	}
	vm := goja.New()
	jsonObject := vm.Get("JSON").ToObject(vm)
	parse, _ := goja.AssertFunction(jsonObject.Get("parse"))
	stringify, _ := goja.AssertFunction(jsonObject.Get("stringify"))
	timer := time.AfterFunc(evaluationTimeout, func() { vm.Interrupt("tempo de avaliação excedido") })
	defer timer.Stop()
	inputValue, err := parse(goja.Undefined(), vm.ToValue(string(data)))
	if err != nil {
		return nil, err
	}
	if err = vm.Set("$", inputValue); err != nil {
		return nil, err
	}
	result, err := vm.RunString(script)
	if err != nil {
		return nil, err
	}
	serialized, err := stringify(goja.Undefined(), result)
	if err != nil {
		return nil, err
	}
	if goja.IsUndefined(serialized) {
		return nil, nil
	}
	raw := serialized.String()
	if len(raw) > dataLimit {
		return nil, errors.New("saída da expressão excede 1 MiB")
	}
	var output any
	if err := json.Unmarshal([]byte(raw), &output); err != nil {
		return nil, err
	}
	return output, nil
}

func selectCase(selector *Selector, input Object) (Object, error) {
	var result any
	var err error
	if selector.Evaluator == "javascript" {
		result, err = evaluateJS(selector.Expression, input)
		if err != nil {
			return nil, err
		}
	} else {
		result = input[selector.Expression]
	}
	text := fmt.Sprint(result)
	if result == nil {
		text = "null"
	}
	branch := -1
	for i, key := range selector.Cases {
		if key == text {
			branch = i
			break
		}
	}
	return Object{"branch": branch, "result": result, "selectedCase": text}, nil
}

func transformJQ(input Object) (Object, error) {
	source, ok := input["queryExpression"].(string)
	if !ok || source == "" || len(source) > expressionLimit {
		return nil, errors.New("queryExpression ausente ou inválida")
	}
	query, err := gojq.Parse(source)
	if err != nil {
		return nil, err
	}
	document := Object{}
	for k, v := range input {
		if k != "queryExpression" {
			document[k] = v
		}
	}
	ctx, cancel := context.WithTimeout(context.Background(), evaluationTimeout)
	defer cancel()
	iter := query.RunWithContext(ctx, document)
	results := []any{}
	size := 0
	for {
		result, ok := iter.Next()
		if !ok {
			break
		}
		if err, ok := result.(error); ok {
			return nil, err
		}
		bytes, err := json.Marshal(result)
		if err != nil {
			return nil, err
		}
		size += len(bytes)
		if size > dataLimit || len(results) >= 1000 {
			return nil, errors.New("a transformação jq excedeu o limite de resultados")
		}
		results = append(results, result)
	}
	var first any
	if len(results) > 0 {
		first = results[0]
	}
	return Object{"result": first, "resultList": results}, nil
}

func waitDuration(value any) (time.Duration, error) {
	switch v := value.(type) {
	case float64:
		if v >= 0 && v <= 31536000 && v == float64(int(v)) {
			return time.Duration(v) * time.Second, nil
		}
	case int:
		if v >= 0 && v <= 31536000 {
			return time.Duration(v) * time.Second, nil
		}
	case string:
		if duration, err := time.ParseDuration(v); err == nil && duration >= 0 && duration <= 31536000*time.Second {
			return duration, nil
		}
	}
	return 0, errors.New("duração inválida; use segundos ou um valor como 30s ou 5m")
}
