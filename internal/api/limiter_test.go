package api

import (
	"fmt"
	"testing"
	"time"
)

func TestIPBruteLimiter_HardCapacityBound(t *testing.T) {
	t.Parallel()

	lim := newIPBruteLimiter(time.Now)
	for i := range adminMaxTrackedIPs * 3 {
		lim.recordFailure(fmt.Sprintf("203.0.113.%d", i))
	}

	if got := len(lim.records); got > adminMaxTrackedIPs {
		t.Fatalf("records size = %d, exceeds hard cap %d", got, adminMaxTrackedIPs)
	}
	if got := lim.order.Len(); got != len(lim.records) {
		t.Fatalf("order list len %d != records len %d", got, len(lim.records))
	}
}
