package apiserver

import (
	"slices"
	"testing"

	"github.com/jonboulle/clockwork"

	"github.com/YukinaMochizuki/tower/internal/provider"
	"github.com/YukinaMochizuki/tower/internal/provider/fake"
)

// TestABuildDependsOnTheImagesItsDockerfileNames: the images a build's
// FROMs and COPY --froms name are what it depends on, by digest, read past
// continuation lines in the escape character its parser directive names;
// an earlier stage, by name or index, scratch and a build argument are
// none.
func TestABuildDependsOnTheImagesItsDockerfileNames(t *testing.T) {
	t.Parallel()
	p := fake.New("t1", clockwork.NewRealClock())
	p.SetImage("debian:bookworm", provider.ImageConfig{Digest: "sha256:d"})
	p.SetImage("golang:1.24", provider.ImageConfig{Digest: "sha256:g"})
	p.SetImage("ghcr.io/astral-sh/uv:0.5", provider.ImageConfig{Digest: "sha256:u"})
	p.SetMissingImage("gone:1")
	dockerfile := "# syntax=docker/dockerfile:1\n" +
		"# escape=`\n" +
		"ARG BASE=debian:bookworm\n" +
		"FROM --platform=linux/amd64 golang:1.24 AS build\n" +
		"RUN go build ./... `\n" +
		"  && echo done\n" +
		"FROM $BASE\n" +
		"FROM scratch AS empty\n" +
		"FROM debian:bookworm\n" +
		"# COPY --from=commented:1 / /\n" +
		"COPY --from=build /out /usr/local/bin\n" +
		"COPY --from=0 /out /opt\n" +
		"COPY --chown=1000 `\n" +
		"  --from=ghcr.io/astral-sh/uv:0.5 /uv /bin/\n" +
		"COPY --from=gone:1 /x /x\n"
	got, err := fromDigests(t.Context(), p, dockerfile)
	if err != nil {
		t.Fatal(err)
	}
	want := []string{"golang:1.24@sha256:g", "debian:bookworm@sha256:d", "ghcr.io/astral-sh/uv:0.5@sha256:u", "gone:1@missing"}
	if !slices.Equal(got, want) {
		t.Errorf("fromDigests = %q, want %q", got, want)
	}
}
