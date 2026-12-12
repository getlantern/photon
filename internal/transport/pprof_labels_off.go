//go:build !photonlabels

package transport

// Without the photonlabels build tag, goroutines carry no labels
// (pprof_labels.go), and labelID takes no room.

type labelID struct{}

func newLabelID() labelID { return labelID{} }

func labelGoroutine(string, labelID) {}
