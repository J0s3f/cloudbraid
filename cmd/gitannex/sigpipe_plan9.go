//go:build plan9

package gitannex

// catchSIGPIPE does nothing as Plan 9 has no SIGPIPE.
func catchSIGPIPE() (stop func()) {
	return func() {}
}
