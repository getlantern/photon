package interop

import (
	"fmt"
	"testing"

	"github.com/getlantern/photon/internal/transport"
)

// Scratch: why photon's path sender stops during Bulk. Never merge.
func BenchmarkZZStop(b *testing.B) {
	transport.StopReset()
	b.Run("bulk", BenchmarkScoreBulk)
	fmt.Println(transport.StopReport())
}
