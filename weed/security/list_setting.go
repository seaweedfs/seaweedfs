package security

import (
	"fmt"
	"reflect"
	"strings"

	"github.com/seaweedfs/seaweedfs/weed/util"
)

// listSetting returns the entries of key, which is comma separated text or an
// array. Another shape is an error: viper would read it as an empty list.
func listSetting(config *util.ViperProxy, key string) ([]string, error) {
	value := reflect.ValueOf(config.Get(key))
	if value.Kind() != reflect.Slice {
		text, err := textSetting(config, key)
		return util.StringSplit(text, ","), err
	}
	var list []string
	for i := range value.Len() {
		entry := value.Index(i).Interface()
		if !isScalar(entry) {
			return nil, fmt.Errorf("%s in security.toml has an entry that is not text", key)
		}
		list = append(list, strings.Split(fmt.Sprint(entry), ",")...)
	}
	return list, nil
}

// listText is listSetting as comma separated text.
func listText(config *util.ViperProxy, key string) (string, error) {
	list, err := listSetting(config, key)
	return strings.Join(list, ","), err
}

// textSetting is GetString with an error for an array or a table, which
// GetString reads as "".
func textSetting(config *util.ViperProxy, key string) (string, error) {
	if value := config.Get(key); value != nil && !isScalar(value) {
		return "", fmt.Errorf("%s in security.toml has to be text", key)
	}
	return config.GetString(key), nil
}

func isScalar(value any) bool {
	switch reflect.ValueOf(value).Kind() {
	case reflect.Invalid, reflect.Map, reflect.Slice:
		return false
	}
	return true
}
