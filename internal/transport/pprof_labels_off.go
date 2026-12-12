//go:build !photonlabels

package transport

// Without the photonlabels build tag, goroutines carry no labels
// (pprof_labels.go).

func newLabelID() string { return "" }

func labelGoroutine(role, server string) {}
