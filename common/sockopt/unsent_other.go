//go:build !linux

package sockopt

// Others don't have it, or don't apply it to a write but only to what they report about the
// socket, which makes no difference when everything gets written that the system takes.
func limitUnsent(fd uintptr, bytes int) error { return nil }
