package interop

import (
	"fmt"
	"testing"

	"github.com/getlantern/photon/internal/transport"
)

// Scratch: how often the reader's open is used. Never merge.
func BenchmarkZZOpen(b *testing.B) {
	transport.OpenStats()
	b.Run("bulk", BenchmarkScoreBulk)
	fmt.Println(transport.OpenStats())
}
