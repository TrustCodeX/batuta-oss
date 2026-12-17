package main

import (
	"fmt"
	"net/http"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"time"
)

type predicate func(Object) bool

type filterParser struct {
	tokens []string
	index  int
	fields map[string]string
	// Optional exact conjunction for storage engines that can filter before paging.
	exact    func(string, []string)
	residual bool
}

var queryToken = regexp.MustCompile(`^\s*(>=|<=|<>|!=|=|>|<|\(|\)|,|'(?:[^']|'')*'|"(?:\\.|[^"\\])*"|[a-zA-Z0-9_:@%.*+-]+)`)

func parseFilter(query string, fields map[string]string) (predicate, error) {
	return (&filterParser{fields: fields}).parse(query)
}

func (p *filterParser) parse(query string) (predicate, error) {
	query = strings.TrimSpace(query)
	if query == "" || query == "*" {
		return func(Object) bool { return true }, nil
	}
	if len(query) > 2048 {
		return nil, fmt.Errorf("filtro excede 2048 caracteres")
	}
	for query != "" {
		match := queryToken.FindStringSubmatch(query)
		if match == nil {
			return nil, fmt.Errorf("caractere inválido no filtro")
		}
		p.tokens = append(p.tokens, match[1])
		query = strings.TrimSpace(query[len(match[0]):])
	}
	result, err := p.expr(0)
	if err != nil {
		return nil, err
	}
	if p.index != len(p.tokens) {
		return nil, fmt.Errorf("trecho inesperado após o filtro")
	}
	return result, nil
}

func (p *filterParser) next() string {
	if p.index >= len(p.tokens) {
		return ""
	}
	token := p.tokens[p.index]
	p.index++
	return token
}

func (p *filterParser) take(literal string) bool {
	if p.index < len(p.tokens) && strings.EqualFold(p.tokens[p.index], literal) {
		p.index++
		return true
	}
	return false
}

func (p *filterParser) expr(depth int) (predicate, error) {
	if depth > 20 {
		return nil, fmt.Errorf("filtro muito aninhado")
	}
	left, err := p.and(depth)
	if err != nil {
		return nil, err
	}
	for p.take("OR") {
		p.residual = true
		right, err := p.and(depth)
		if err != nil {
			return nil, err
		}
		prior := left
		left = func(value Object) bool { return prior(value) || right(value) }
	}
	return left, nil
}

func (p *filterParser) and(depth int) (predicate, error) {
	left, err := p.term(depth)
	if err != nil {
		return nil, err
	}
	for p.take("AND") {
		right, err := p.term(depth)
		if err != nil {
			return nil, err
		}
		prior := left
		left = func(value Object) bool { return prior(value) && right(value) }
	}
	return left, nil
}

func (p *filterParser) term(depth int) (predicate, error) {
	if depth > 20 {
		return nil, fmt.Errorf("filtro muito aninhado")
	}
	if p.take("NOT") {
		p.residual = true
		val, err := p.term(depth + 1)
		if err != nil {
			return nil, err
		}
		return func(value Object) bool { return !val(value) }, nil
	}
	if p.take("(") {
		val, err := p.expr(depth + 1)
		if err != nil {
			return nil, err
		}
		if !p.take(")") {
			return nil, fmt.Errorf("feche os parênteses do filtro")
		}
		return val, nil
	}
	field := p.fields[strings.ToLower(p.next())]
	if field == "" {
		return nil, fmt.Errorf("campo de pesquisa desconhecido")
	}
	op := strings.ToUpper(p.next())
	negated := false
	if op == "NOT" {
		negated = true
		op = strings.ToUpper(p.next())
	}
	if op == "IN" {
		if !p.take("(") {
			return nil, fmt.Errorf("IN requer uma lista entre parênteses")
		}
		options := []string{}
		for {
			val, err := p.value()
			if err != nil {
				return nil, err
			}
			options = append(options, val)
			if !p.take(",") {
				break
			}
		}
		if !p.take(")") {
			return nil, fmt.Errorf("feche a lista do IN")
		}
		if !negated && p.exact != nil {
			p.exact(field, options)
		} else {
			p.residual = true
		}
		return func(item Object) bool {
			for _, option := range options {
				if compareField(field, item[field], option) == 0 {
					return !negated
				}
			}
			return negated
		}, nil
	}
	value, err := p.value()
	if err != nil {
		return nil, err
	}
	if op == "=" && p.exact != nil {
		p.exact(field, []string{value})
	} else {
		p.residual = true
	}
	if op == "LIKE" {
		pattern := "^" + strings.ReplaceAll(strings.ReplaceAll(regexp.QuoteMeta(value), "%", ".*"), "_", ".") + "$"
		regex, err := regexp.Compile(pattern)
		if err != nil {
			return nil, err
		}
		return func(item Object) bool { return regex.MatchString(fmt.Sprint(item[field])) != negated }, nil
	}
	if negated {
		return nil, fmt.Errorf("NOT aceita IN ou LIKE")
	}
	switch op {
	case "=", "!=", "<>", ">", "<", ">=", "<=":
	default:
		return nil, fmt.Errorf("operador de pesquisa desconhecido: %s", op)
	}
	return func(item Object) bool {
		diff := compareField(field, item[field], value)
		switch op {
		case "=":
			return diff == 0
		case "!=", "<>":
			return diff != 0
		case "<":
			return diff < 0
		case ">":
			return diff > 0
		case "<=":
			return diff <= 0
		default:
			return diff >= 0
		}
	}, nil
}

func (p *filterParser) value() (string, error) {
	token := p.next()
	if token == "" || token == "," || token == ")" || token == "(" {
		return "", fmt.Errorf("valor de pesquisa ausente")
	}
	if token[0] == '\'' {
		return strings.ReplaceAll(token[1:len(token)-1], "''", "'"), nil
	}
	if token[0] == '"' {
		return strconv.Unquote(token)
	}
	return token, nil
}

func compareField(field string, got any, want string) int {
	if got == nil {
		if strings.EqualFold(want, "null") {
			return 0
		}
		return -1
	}
	if number, ok := asNumber(got); ok {
		target, err := strconv.ParseFloat(want, 64)
		if err != nil {
			if at, dateErr := time.Parse(time.RFC3339, want); dateErr == nil {
				target = float64(at.UnixMilli())
			} else {
				return strings.Compare(fmt.Sprint(got), want)
			}
		}
		if number > target {
			return 1
		}
		if number < target {
			return -1
		}
		return 0
	}
	value := fmt.Sprint(got)
	if field == "status" {
		return strings.Compare(strings.ToUpper(value), strings.ToUpper(want))
	}
	return strings.Compare(value, want)
}

func asNumber(value any) (float64, bool) {
	switch n := value.(type) {
	case float64:
		return n, true
	case int:
		return float64(n), true
	case int64:
		return float64(n), true
	default:
		return 0, false
	}
}

func searchPage(items []Object, r *http.Request, fields map[string]string, defaultSort string) Object {
	offset, limit, field, ascending := searchOptions(r, fields, defaultSort)
	sort.SliceStable(items, func(i, j int) bool {
		left, right := items[i][field], items[j][field]
		cmp := compareField(field, left, fmt.Sprint(right))
		if right == nil {
			cmp = 1
			if left == nil {
				cmp = 0
			}
		}
		if cmp == 0 {
			return fmt.Sprint(items[i]["workflowId"], items[i]["taskId"]) < fmt.Sprint(items[j]["workflowId"], items[j]["taskId"])
		}
		if ascending {
			return cmp < 0
		}
		return cmp > 0
	})
	offset = max(0, min(offset, len(items)))
	return Object{"totalHits": len(items), "results": items[offset:min(len(items), offset+limit)]}
}

func searchOptions(r *http.Request, fields map[string]string, defaultSort string) (int, int, string, bool) {
	q := r.URL.Query()
	offset, _ := strconv.Atoi(q.Get("start"))
	limit, _ := strconv.Atoi(q.Get("size"))
	if limit < 1 || limit > 200 {
		limit = 50
	}
	field, order, _ := strings.Cut(q.Get("sort"), ":")
	field = fields[strings.ToLower(field)]
	if field == "" {
		field = defaultSort
	}
	return max(0, offset), limit, field, strings.EqualFold(order, "asc")
}

var workflowSearchFields = map[string]string{
	"workflowtype": "workflowType", "workflowname": "workflowType", "workflowid": "workflowId",
	"correlationid": "correlationId", "status": "status", "version": "version", "starttime": "startTime",
	"updatetime": "updateTime", "endtime": "endTime", "priority": "priority", "reasonforincompletion": "reasonForIncompletion",
}

var taskSearchFields = map[string]string{
	"taskid": "taskId", "taskdefname": "taskDefName", "tasktype": "taskType", "status": "status",
	"referencetaskname": "referenceTaskName", "workflowinstanceid": "workflowInstanceId", "workflowid": "workflowInstanceId",
	"workflowtype": "workflowType", "workerid": "workerId", "domain": "domain", "scheduledtime": "scheduledTime",
	"starttime": "startTime", "endtime": "endTime", "retrycount": "retryCount",
}

func containsAny(needle string, values ...string) bool {
	if needle == "" || needle == "*" {
		return true
	}
	for _, value := range values {
		if strings.Contains(strings.ToLower(value), needle) {
			return true
		}
	}
	return false
}

func (a *api) taskSearch(w http.ResponseWriter, r *http.Request) error {
	query := r.URL.Query()
	matches, err := parseFilter(query.Get("query"), taskSearchFields)
	if err != nil {
		return problem(400, err.Error())
	}
	needle := strings.ToLower(query.Get("freeText"))
	return a.show(w, func(s *State) any {
		items := []Object{}
		for _, run := range s.Runs {
			for _, attempts := range run.Tasks {
				for _, task := range attempts {
					view := taskView(task, run.ID, false)
					view["workflowType"] = run.Definition.Name
					if matches(view) && containsAny(needle, task.ID, task.Queue, task.Ref, task.Worker, run.ID, run.Definition.Name) {
						items = append(items, view)
					}
				}
			}
		}
		return searchPage(items, r, taskSearchFields, "scheduledTime")
	})
}
