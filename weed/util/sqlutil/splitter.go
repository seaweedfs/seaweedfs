package sqlutil

import (
	"slices"
	"strings"
	"unicode"
	"unicode/utf8"
)

// SplitStatements splits a query string into individual SQL statements.
// This robust implementation handles SQL comments, quoted strings, and escaped characters.
//
// Features:
// - Handles single-line comments (-- comment)
// - Handles multi-line comments (/* comment */)
// - Properly escapes single quotes in strings ('don”t')
// - Properly escapes double quotes in identifiers ("column""name")
// - Ignores semicolons within quoted strings and comments
// - Returns clean, trimmed statements with empty statements filtered out
func SplitStatements(query string) []string {
	var statements []string
	var current strings.Builder

	query = strings.TrimSpace(query)
	if query == "" {
		return []string{}
	}

	runes := []rune(query)
	i := 0

	for i < len(runes) {
		char := runes[i]

		// Handle single-line comments (-- comment)
		if char == '-' && i+1 < len(runes) && runes[i+1] == '-' {
			// Skip the entire comment without including it in any statement
			for i < len(runes) && runes[i] != '\n' && runes[i] != '\r' {
				i++
			}
			// Skip the newline if present
			if i < len(runes) {
				i++
			}
			continue
		}

		// Handle multi-line comments (/* comment */)
		if char == '/' && i+1 < len(runes) && runes[i+1] == '*' {
			// Skip the /* opening
			i++
			i++

			// Skip to end of comment or end of input without including content
			for i < len(runes) {
				if runes[i] == '*' && i+1 < len(runes) && runes[i+1] == '/' {
					i++ // Skip the *
					i++ // Skip the /
					break
				}
				i++
			}
			continue
		}

		if char == '$' && (i == 0 || !isIdentifierRune(runes[i-1])) {
			if tagEnd := dollarTagEnd(runes, i); tagEnd > 0 {
				end := dollarQuoteEnd(runes, runes[i:tagEnd+1], tagEnd+1)
				current.WriteString(string(runes[i:end]))
				i = end
				continue
			}
		}

		// Handle single-quoted strings
		if char == '\'' {
			escapeString := isEscapeStringPrefix(runes, i)
			current.WriteRune(char)
			i++

			for i < len(runes) {
				char = runes[i]
				current.WriteRune(char)

				if escapeString && char == '\\' && i+1 < len(runes) {
					i++
					current.WriteRune(runes[i])
				} else if char == '\'' {
					// Check if it's an escaped quote
					if i+1 < len(runes) && runes[i+1] == '\'' {
						i++ // Skip the next quote (it's escaped)
						if i < len(runes) {
							current.WriteRune(runes[i])
						}
					} else if next := stringContinuation(runes, i+1); next > 0 {
						current.WriteString(string(runes[i+1 : next+1]))
						i = next
					} else {
						break // End of string
					}
				}
				i++
			}
			i++
			continue
		}

		// Handle double-quoted identifiers
		if char == '"' {
			current.WriteRune(char)
			i++

			for i < len(runes) {
				char = runes[i]
				current.WriteRune(char)

				if char == '"' {
					// Check if it's an escaped quote
					if i+1 < len(runes) && runes[i+1] == '"' {
						i++ // Skip the next quote (it's escaped)
						if i < len(runes) {
							current.WriteRune(runes[i])
						}
					} else {
						break // End of identifier
					}
				}
				i++
			}
			i++
			continue
		}

		// Handle semicolon (statement separator)
		if char == ';' {
			stmt := strings.TrimSpace(current.String())
			if stmt != "" {
				statements = append(statements, stmt)
			}
			current.Reset()
		} else {
			current.WriteRune(char)
		}
		i++
	}

	// Add any remaining statement
	if current.Len() > 0 {
		stmt := strings.TrimSpace(current.String())
		if stmt != "" {
			statements = append(statements, stmt)
		}
	}

	if len(statements) == 0 {
		return []string{}
	}
	return statements
}

// isEscapeStringPrefix reports whether the quote at runes[i] opens an E'...' string, where a backslash escapes
func isEscapeStringPrefix(runes []rune, i int) bool {
	if i == 0 || (runes[i-1] != 'E' && runes[i-1] != 'e') {
		return false
	}
	if i == 1 {
		return true
	}
	return !isIdentifierRune(runes[i-2])
}

// stringContinuation returns the index of the quote that continues a string closed just before runes[i], or -1.
// As in PostgreSQL, the whitespace between the two parts must contain a newline.
func stringContinuation(runes []rune, i int) int {
	newline := false
	for ; i < len(runes); i++ {
		switch runes[i] {
		case '\n':
			newline = true
		case ' ', '\t', '\r', '\f':
		case '\'':
			if newline {
				return i
			}
			return -1
		default:
			return -1
		}
	}
	return -1
}

func isIdentifierRune(r rune) bool {
	return r == '_' || r == '$' || r >= utf8.RuneSelf || unicode.IsLetter(r) || unicode.IsDigit(r)
}

// dollarQuoteEnd returns the index just past the first tag at or after runes[from], or len(runes).
// The tag has no $ between its delimiters, so candidate matches never overlap and the scan is linear.
func dollarQuoteEnd(runes, tag []rune, from int) int {
	for j := from; j+len(tag) <= len(runes); j++ {
		if runes[j] == '$' && slices.Equal(runes[j:j+len(tag)], tag) {
			return j + len(tag)
		}
	}
	return len(runes)
}

// dollarTagEnd returns the index of the $ that closes a $tag$ opening at runes[i], or -1
func dollarTagEnd(runes []rune, i int) int {
	for j := i + 1; j < len(runes); j++ {
		r := runes[j]
		if r == '$' {
			return j
		}
		if !isIdentifierRune(r) || (j == i+1 && r >= '0' && r <= '9') {
			return -1
		}
	}
	return -1
}
