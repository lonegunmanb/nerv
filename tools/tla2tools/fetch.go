// Package tla2tools provides the developer toolchain's pinned TLC artifact API.
package tla2tools

import (
	"context"
	"errors"
	"io"
)

const (
	PinnedURL    = "https://github.com/tlaplus/tlaplus/releases/download/v1.7.1/tla2tools.jar"
	PinnedSHA256 = "d532ba31aafe17afba1130f92410d9257454ff7393d1eb2fe032f0c07f352da5"
	URLEnvVar    = "NERV_TLA2TOOLS_URL"
	PathEnvVar   = "TLA2TOOLS_JAR"
)

var errNotImplemented = errors.New("tla2tools: pending implementation in next worker")

func ResolveJarPath(_ string) string { return "" }

func VerifyFileSHA256(_, _ string) error { return errNotImplemented }

func EnsureWithChecksum(_ context.Context, _, _, _ string, _ io.Writer) error {
	return errNotImplemented
}

func Ensure(_ context.Context, _ string, _ io.Writer) error { return errNotImplemented }
