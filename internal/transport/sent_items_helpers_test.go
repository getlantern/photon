package transport

import (
	"maps"
	"slices"
)

// sentOf builds a sent-item ring from a map literal, in ascending order.
func sentOf(m map[uint64]*sendItem) sentItems {
	var s sentItems
	for _, n := range slices.Sorted(maps.Keys(m)) {
		s.set(n, m[n])
	}
	return s
}
