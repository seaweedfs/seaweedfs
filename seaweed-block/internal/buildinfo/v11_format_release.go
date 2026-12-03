//go:build !swblock_v11_format

package buildinfo

// V11FormatDraft is false in a release build: the v1.1 store format is not
// declared.
const V11FormatDraft = false
