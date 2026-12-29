//go:build !plan9

package gitannex

import (
	"os"
	"os/signal"
	"syscall"
)

// catchSIGPIPE stops a closed pipe from killing the process until the returned
// function is called.
func catchSIGPIPE() (stop func()) {
	sigpipe := make(chan os.Signal, 1)
	signal.Notify(sigpipe, syscall.SIGPIPE)
	return func() { signal.Stop(sigpipe) }
}
