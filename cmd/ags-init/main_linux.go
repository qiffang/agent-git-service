// The private PID 1 helper executes one read-only Smart HTTP request.
package main

import (
	"os"

	"github.com/ngaut/agent-git-service/internal/drive9/native"
)

func main() {
	if native.RunInit() != nil {
		os.Exit(1)
	}
}
