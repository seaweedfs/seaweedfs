# A build that makes, renames and maps files of its own, twice.
set -eu
mkdir src cache tmp
cat > src/main.go <<'GO'
package main

import (
	"encoding/json"
	"fmt"
)

func main() {
	data, _ := json.Marshal(map[string]int{"answer": 42})
	fmt.Println(string(data))
}
GO
cd src
export GOCACHE="$PWD/../cache" GOTMPDIR="$PWD/../tmp" GOFLAGS=-buildvcs=false GOTOOLCHAIN=local CGO_ENABLED=0
cat > go.mod <<'MOD'
module job
MOD
go build -o ../first .
rm -rf ../tmp/*
go build -a -o ../second .
cmp ../first ../second
test "$(../second)" = '{"answer":42}'
