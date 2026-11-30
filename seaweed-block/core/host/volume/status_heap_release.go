//go:build !swblock_lab_bigvol

package volume

import "net/http"

func registerLabHeapProfile(_ *http.ServeMux) {}
