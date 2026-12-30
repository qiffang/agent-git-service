// Install as proc-receive in the immutable hooks directory. The launcher
// provides exactly one socket in this operation's private mount namespace.
package main

import (
	"io"
	"net"
	"os"
	"time"

	"github.com/ngaut/agent-git-service/internal/drive9/receive"
)

var socket = "/run/ags/publish.sock"

func main() {
	c, err := net.DialTimeout("unix", socket, 2*time.Second)
	if err != nil {
		os.Exit(1)
	}
	defer c.Close()
	go func() {
		if _, err := io.Copy(c, os.Stdin); err != nil {
			c.Close()
			return
		}
		c.(*net.UnixConn).CloseWrite()
	}()
	if err := receive.Relay(os.Stdout, c); err != nil {
		os.Exit(1)
	}
}
