package policy

import "slices"

// Clone returns a deep copy of a document, or nil for nil. Every request of a session gets
// one of the trust policy of its role, so it does not go through JSON.
func (d *PolicyDocument) Clone() *PolicyDocument {
	if d == nil {
		return nil
	}
	copied := *d
	copied.Statement = slices.Clone(d.Statement)
	for i := range copied.Statement {
		s := &copied.Statement[i]
		s.Principal, s.NotPrincipal = CloneValue(s.Principal), CloneValue(s.NotPrincipal)
		s.Action, s.NotAction = slices.Clone(s.Action), slices.Clone(s.NotAction)
		s.Resource, s.NotResource = slices.Clone(s.Resource), slices.Clone(s.NotResource)
		if s.Condition != nil {
			conditions := make(map[string]map[string]interface{}, len(s.Condition))
			for operator, keys := range s.Condition {
				conditions[operator], _ = CloneValue(keys).(map[string]interface{})
			}
			s.Condition = conditions
		}
	}
	return &copied
}

// CloneValue returns a deep copy of a value as JSON has them.
func CloneValue(value interface{}) interface{} {
	switch value := value.(type) {
	case map[string]interface{}:
		if value == nil {
			return value
		}
		copied := make(map[string]interface{}, len(value))
		for key, element := range value {
			copied[key] = CloneValue(element)
		}
		return copied
	case []interface{}:
		copied := slices.Clone(value)
		for i := range copied {
			copied[i] = CloneValue(copied[i])
		}
		return copied
	case []string:
		return slices.Clone(value)
	}
	return value
}
