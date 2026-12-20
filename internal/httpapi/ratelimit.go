package httpapi

import (
	"sync"
	"time"

	"golang.org/x/time/rate"
)

const (
	controlBurst = 20
	controlEvery = time.Second / 5
)

// accountLimiter lets every account send controlBurst controls at once and then one per controlEvery (API-17).
type accountLimiter struct {
	mu       sync.Mutex
	accounts map[string]*rate.Limiter
}

func (l *accountLimiter) allow(account string) bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	lim, ok := l.accounts[account]
	if !ok {
		// A full bucket is the same as a new one, so only accounts of the last seconds stay.
		for id, old := range l.accounts {
			if old.Tokens() >= controlBurst {
				delete(l.accounts, id)
			}
		}
		lim = rate.NewLimiter(rate.Every(controlEvery), controlBurst)
		l.accounts[account] = lim
	}
	return lim.Allow()
}
