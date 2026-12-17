package batuta

import (
	"math/rand/v2"
	"time"
)

// ReconnectDelay returns a randomized backoff for a failed broker or poll.
// The initial interval is 250–500 ms. It doubles up to 2.5–5 seconds.
// Pass it directly to nats.CustomReconnectDelay or restart at 1 after success.
func ReconnectDelay(attempt int) time.Duration {
	ceiling := min(5*time.Second, 500*time.Millisecond<<min(max(attempt, 1)-1, 4))
	return jitter(ceiling)
}

func jitter(ceiling time.Duration) time.Duration {
	return ceiling/2 + rand.N(ceiling/2)
}
