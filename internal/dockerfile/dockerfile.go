// Package dockerfile finds the images a Dockerfile names, without building
// it.
package dockerfile

import (
	"os"
	"strings"
	"unicode"
)

// Words are the words of a Dockerfile that may name an image: it is split
// at blanks, quotes and what no reference holds (= , \ and `), so an image
// is found wherever it is written: a FROM, a COPY --from, a RUN --mount's
// from=, an ARG's default, before a line's continuation. In a word, $NAME
// and ${NAME} are the default of the Dockerfile's ARG NAME, so an ARG's
// default with a tag after it, or a tag that is one, is found too. What is
// not is a build argument given apart from the Dockerfile, or a
// ${NAME:-word} or ${NAME:+word}, which BuildKit expands and this does not.
func Words(text string) []string {
	words := strings.FieldsFunc(text, func(r rune) bool { return unicode.IsSpace(r) || strings.ContainsRune("=\"',\\`", r) })
	args := argDefaults(text)
	for i, w := range words {
		if strings.Contains(w, "$") {
			words[i] = os.Expand(w, func(name string) string { return args[name] })
		}
	}
	return words
}

// argDefaults is the default of each ARG of a Dockerfile, text, by its
// name, unquoted; one declared twice has its last.
func argDefaults(text string) map[string]string {
	args := map[string]string{}
	for _, line := range strings.Split(text, "\n") {
		f := strings.Fields(line)
		if len(f) < 2 || !strings.EqualFold(f[0], "ARG") {
			continue
		}
		for _, kv := range f[1:] {
			if name, value, ok := strings.Cut(kv, "="); ok {
				args[name] = strings.Trim(value, `"'`)
			}
		}
	}
	return args
}
