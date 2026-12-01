package s3notification

import "strings"

// Match is a rule an event matched: the record's configurationId and the
// target it is published to.
type Match struct {
	ID     string
	Target string
}

// Match returns every rule that covers eventName (such as s3:ObjectCreated:Put)
// for the object key, in configuration order. An event matching several rules
// matches each, as AWS delivers one record per rule.
func (c *Configuration) Match(eventName, key string) []Match {
	if c == nil {
		return nil
	}
	var matches []Match
	for i := range c.Rules {
		rule := &c.Rules[i]
		if rule.matches(eventName, key) {
			matches = append(matches, Match{ID: rule.ID, Target: rule.Target})
		}
	}
	return matches
}

func (r *Rule) matches(eventName, key string) bool {
	if !strings.HasPrefix(key, r.Prefix) || !strings.HasSuffix(key, r.Suffix) {
		return false
	}
	for _, configured := range r.Events {
		if eventMatches(configured, eventName) {
			return true
		}
	}
	return false
}

// eventMatches reports whether a configured event, possibly a category
// wildcard such as s3:ObjectCreated:*, covers eventName.
func eventMatches(configured, eventName string) bool {
	if category, ok := strings.CutSuffix(configured, "*"); ok {
		return len(eventName) > len(category) && strings.HasPrefix(eventName, category)
	}
	return configured == eventName
}
