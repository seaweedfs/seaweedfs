package main

import (
	"fmt"
	"strings"
	"testing"
)

// blockmaster's pod and the pods of the volumes have one class. blockmaster is
// told only of another one than its own default: an older image, which does not
// know the flag, starts with the chart's values, and with the values of a
// release that has no such key, as helm upgrade --reuse-values keeps them.
func TestChartGivesTheVolumesTheirPriorityClass(t *testing.T) {
	const noKey = "no such key" // as --reuse-values from a release without it
	for _, c := range []struct {
		values map[string]any
		compat any // launcherPriorityClassFlag
		want   string
	}{
		{nil, true, "class system-node-critical, tolerations <nil>, flags []"},
		{map[string]any{"priorityClassName": "mine"}, true, "class mine, tolerations <nil>, flags [--launcher-priority-class=mine]"},
		{map[string]any{"priorityClassName": "mine"}, noKey, "class mine, tolerations <nil>, flags [--launcher-priority-class=mine]"},
		{map[string]any{"priorityClassName": ""}, true, "class <nil>, tolerations <nil>, flags [--launcher-priority-class=]"},
		{map[string]any{"priorityClassName": ""}, noKey, "class <nil>, tolerations <nil>, flags [--launcher-priority-class=]"},
		{map[string]any{"priorityClassName": ""}, false, "class <nil>, tolerations <nil>, flags []"},
		{map[string]any{"priorityClassName": "mine"}, false, "class mine, tolerations <nil>, flags []"},
		{map[string]any{"tolerations": []any{map[string]any{"key": "db", "operator": "Exists"}}}, true, "class system-node-critical, tolerations [map[key:db operator:Exists]], flags []"},
		{map[string]any{"priorityClassName": nil}, noKey, "class <nil>, tolerations <nil>, flags []"}, // no such key
	} {
		docs := renderChartTemplate(t, "blockmaster.yaml", func(v map[string]any) {
			v["blockmaster"].(map[string]any)["nodeSelector"] = map[string]any{"kubernetes.io/hostname": "n1"}
			mergeValues(v["blockmaster"].(map[string]any), c.values)
			compat := v["compat"].(map[string]any)
			if c.compat == noKey {
				delete(compat, "launcherPriorityClassFlag")
			} else {
				compat["launcherPriorityClassFlag"] = c.compat
			}
			for k, over := range c.values {
				if over == nil {
					delete(v["blockmaster"].(map[string]any), k) // as Helm does for null
				}
			}
		})
		pod := docs[0]["spec"].(map[string]any)["template"].(map[string]any)["spec"].(map[string]any)
		flags := []string{}
		for _, arg := range pod["containers"].([]any)[0].(map[string]any)["args"].([]any) {
			if strings.HasPrefix(arg.(string), "--launcher-priority-class") {
				flags = append(flags, arg.(string))
			}
		}
		if got := fmt.Sprintf("class %v, tolerations %v, flags %v", pod["priorityClassName"], pod["tolerations"], flags); got != c.want {
			t.Errorf("%v, compat %v: %s, want %s", c.values, c.compat, got, c.want)
		}
	}
}
