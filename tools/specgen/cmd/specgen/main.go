package main

import (
	"os"

	"github.com/lonegunmanb/nerv/tools/specgen"
)

func main() {
	os.Exit(specgen.RunCLI(os.Args[1:], os.Stdout, os.Stderr))
}
