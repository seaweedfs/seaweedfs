package layout

import (
	"errors"
	"fmt"
	"strconv"
	"strings"
)

// ParseAt parses "<id>,<generation>", a named volume's exact version as a
// command or a process is given it: the id is 32 lower-case hex digits, the
// generation a positive decimal with no leading zero.
func ParseAt(s string) (At, error) {
	idText, genText, ok := strings.Cut(s, ",")
	if !ok {
		return At{}, errors.New("want <id>,<generation>")
	}
	id, err := ParseVolumeID(idText)
	if err != nil {
		return At{}, err
	}
	gen, err := strconv.ParseUint(genText, 10, 64)
	if err != nil || gen == 0 || strconv.FormatUint(gen, 10) != genText {
		return At{}, fmt.Errorf("generation %q is not a positive number", genText)
	}
	return At{VolumeID: id, Gen: gen}, nil
}
