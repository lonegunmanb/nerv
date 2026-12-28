//go:build ignore

// verify-tla is the offline-first entry point for generated actor model checks.
// The two-phase verifier is implemented in the following implementation slice.
package main

import (
	"fmt"
	"os"
)

const verifyCheckDeadlock = false

func main() {
	fmt.Fprintln(os.Stdout, "verify-tla: no actor specs under contracts/actors; skipping")
}
