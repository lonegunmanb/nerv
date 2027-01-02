package main

import "github.com/lonegunmanb/nerv/pkg/plugin/rpc"

func main() {
	rpc.Serve(NewProvider())
}
