package dockerfile

import (
	"slices"
	"testing"
)

// TestWords: an image is a word of the Dockerfile in each form one names it.
func TestWords(t *testing.T) {
	for text, want := range map[string]string{
		"FROM r:5000/p/box@sha256:aa AS base":                      "r:5000/p/box@sha256:aa",
		"FROM x\nCOPY --from=r:5000/p/box:1 /a /b":                 "r:5000/p/box:1",
		"RUN --mount=type=bind,from=r:5000/p/box:1,target=/x true": "r:5000/p/box:1",
		"ARG BASE=\"r:5000/p/box\"\nARG TAG=2\nFROM ${BASE}:$TAG":  "r:5000/p/box:2",
		"FROM r:5000/p/box:1\\\n AS base":                          "r:5000/p/box:1",
	} {
		if got := Words(text); !slices.Contains(got, want) {
			t.Errorf("%q: %q, want %q among them", text, got, want)
		}
	}
}
