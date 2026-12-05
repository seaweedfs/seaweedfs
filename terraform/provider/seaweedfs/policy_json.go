package seaweedfs

import (
	"encoding/json"
	"errors"
	"io"
	"strings"
)

func decodeJSONValue(raw string) (any, error) {
	decoder := json.NewDecoder(strings.NewReader(raw))
	decoder.UseNumber()
	var value any
	if err := decoder.Decode(&value); err != nil {
		return nil, err
	}
	if _, err := decoder.Token(); err != io.EOF {
		return nil, errors.New("invalid JSON: unexpected data after the top-level value")
	}
	return value, nil
}

func normalizeJSONString(raw string) (string, error) {
	value, err := decodeJSONValue(raw)
	if err != nil {
		return "", err
	}

	normalized, err := json.Marshal(value)
	if err != nil {
		return "", err
	}

	return string(normalized), nil
}

func policiesSemanticallyEqual(a string, b string) bool {
	na, errA := normalizePolicyDocument(a)
	nb, errB := normalizePolicyDocument(b)
	if errA == nil && errB == nil {
		return na == nb
	}

	return strings.TrimSpace(a) == strings.TrimSpace(b)
}

func normalizePolicyDocument(raw string) (string, error) {
	value, err := decodeJSONValue(raw)
	if err != nil {
		return "", err
	}

	value = omitNullJSONValues(value)
	document, ok := value.(map[string]any)
	if !ok {
		return "", errors.New("policy document must be a JSON object")
	}
	statements, ok := document["Statement"].([]any)
	if !ok {
		if statement, isObject := document["Statement"].(map[string]any); isObject {
			statements = []any{statement}
			document["Statement"] = statements
		}
	}
	for _, rawStatement := range statements {
		statement, ok := rawStatement.(map[string]any)
		if !ok {
			continue
		}
		if sid, ok := statement["Sid"].(string); ok && sid == "" {
			delete(statement, "Sid")
		}
		if conditions, ok := statement["Condition"].(map[string]any); ok {
			for _, rawOperator := range conditions {
				operator, ok := rawOperator.(map[string]any)
				if !ok {
					continue
				}
				for key, conditionValue := range operator {
					if _, isList := conditionValue.([]any); !isList {
						operator[key] = []any{conditionValue}
					}
				}
			}
		}
		for _, key := range []string{"Action", "NotAction", "Resource", "NotResource"} {
			if item, ok := statement[key].(string); ok {
				if key == "Resource" && item == "" {
					delete(statement, key)
					continue
				}
				statement[key] = []any{item}
			}
			if key == "Resource" {
				if items, ok := statement[key].([]any); ok && len(items) == 1 && items[0] == "" {
					delete(statement, key)
				}
			}
		}
	}
	normalized, err := json.Marshal(value)
	if err != nil {
		return "", err
	}
	return string(normalized), nil
}

func omitNullJSONValues(value any) any {
	switch typed := value.(type) {
	case map[string]any:
		for key, child := range typed {
			if child == nil {
				delete(typed, key)
				continue
			}
			typed[key] = omitNullJSONValues(child)
		}
	case []any:
		for i, child := range typed {
			typed[i] = omitNullJSONValues(child)
		}
	}
	return value
}
