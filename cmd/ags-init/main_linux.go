// The private PID 1 helper executes one Smart HTTP request.
package main

import (
	"os"

	"github.com/ngaut/agent-git-service/internal/drive9/fdlimit"
	"github.com/ngaut/agent-git-service/internal/drive9/native"
)

func main() {
	if fdlimit.Apply(os.Args[1:]) != nil {
		os.Exit(1)
	}
	if native.RunInit() != nil {
		os.Exit(1)
	}
}
