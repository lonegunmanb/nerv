//go:build ignore

package main

import (
	"context"
	"log"
	"os"
	"os/signal"

	"github.com/lonegunmanb/nerv/tools/tla2tools"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()
	jarPath := tla2tools.ResolveJarPath("tools/tla/tla2tools.jar")
	if err := tla2tools.Ensure(ctx, jarPath, os.Stderr); err != nil {
		log.Fatal(err)
	}
}
