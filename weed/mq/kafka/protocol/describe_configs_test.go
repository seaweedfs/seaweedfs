package protocol

import (
	"reflect"
	"testing"
)

func TestParseDescribeConfigsRequestOfSeveralResources(t *testing.T) {
	resources := []DescribeConfigsResource{
		{ResourceType: 2, ResourceName: "one", ConfigNames: []string{"cleanup.policy", "retention.ms"}},
		{ResourceType: 2, ResourceName: "two"},
		{ResourceType: 4, ResourceName: "1", ConfigNames: []string{"log.retention.hours"}},
	}

	for _, tagged := range [][]byte{{0}, {1, 7, 2, 0xAB, 0xCD}} {
		body := []byte{0, byte(len(resources) + 1)}
		for _, r := range resources {
			body = append(body, byte(r.ResourceType))
			body = append(body, FlexibleString(r.ResourceName)...)
			if r.ConfigNames == nil {
				body = append(body, 0)
			} else {
				body = append(body, byte(len(r.ConfigNames)+1))
			}
			for _, name := range r.ConfigNames {
				body = append(body, FlexibleString(name)...)
			}
			body = append(body, tagged...)
		}
		// include_synonyms, include_documentation, tagged fields
		body = append(body, 0, 0, 0)

		got, err := (&Handler{}).parseDescribeConfigsRequest(body, 4)
		if err != nil {
			t.Fatalf("tagged fields %v: %v", tagged, err)
		}
		if !reflect.DeepEqual(got, resources) {
			t.Errorf("tagged fields %v: got %+v, want %+v", tagged, got, resources)
		}
	}
}
