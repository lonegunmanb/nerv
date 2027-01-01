package main

import (
	"github.com/lonegunmanb/nerv/pkg/plugin/rpc"
	"github.com/lonegunmanb/nerv/providers/github"
)

func main() {
	rpc.Serve(github.NewProvider())
}
