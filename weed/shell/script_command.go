package shell

import (
	"regexp"
	"strings"
)

var scriptTokenRegex = regexp.MustCompile(`'.*?'|".*?"|\S+`)

// SplitScriptCommand splits one admin script command into its name and unquoted arguments.
func SplitScriptCommand(chunk string) (name string, args []string, ok bool) {
	parts := scriptTokenRegex.FindAllString(chunk, -1)
	if len(parts) == 0 {
		return "", nil, false
	}
	args = make([]string, 0, len(parts)-1)
	for _, arg := range parts[1:] {
		args = append(args, strings.Trim(arg, "\"'"))
	}
	return strings.TrimSpace(parts[0]), args, true
}

// SplitCommands splits a line into the commands separated by ";". A ";" that is
// escaped, or inside a pair of quotes, belongs to its argument. A quote that is
// never closed holds nothing together.
func SplitCommands(line string) (commands []string) {
	start := 0
	for i := 0; i < len(line); i++ {
		switch line[i] {
		case '\\':
			i++
		case '"', '\'':
			if end := closingQuote(line, i); end > 0 {
				i = end
			}
		case ';':
			commands = append(commands, line[start:i])
			start = i + 1
		}
	}
	return append(commands, line[start:])
}

// closingQuote finds the quote that closes the one at open, or returns -1.
func closingQuote(line string, open int) int {
	for i := open + 1; i < len(line); i++ {
		if line[i] == line[open] {
			return i
		}
		if line[i] == '\\' && line[open] == '"' {
			i++
		}
	}
	return -1
}

type argsApplier interface {
	argsApply(args []string) bool
}

// CommandArgsApply reports whether the named command accepts args and changes the cluster with them.
func CommandArgsApply(name string, args []string) bool {
	for _, c := range Commands {
		if c.Name() == name {
			applier, ok := c.(argsApplier)
			return ok && applier.argsApply(args)
		}
	}
	return false
}
