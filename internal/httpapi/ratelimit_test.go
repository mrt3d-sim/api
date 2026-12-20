package httpapi

import (
	"fmt"
	"testing"
	"testing/synctest"
	"time"

	"golang.org/x/time/rate"
)

func TestAccountLimiter(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		l := accountLimiter{accounts: map[string]*rate.Limiter{}}
		sent := func(account string) (n int) {
			for range 100 {
				if l.allow(account) {
					n++
				}
			}
			return n
		}
		for _, step := range []struct {
			wait    time.Duration
			account string
			want    int
		}{
			{0, "a", 20}, {0, "a", 0}, {0, "b", 20}, {200 * time.Millisecond, "a", 1}, {time.Second, "a", 5}, {time.Minute, "a", 20},
		} {
			time.Sleep(step.wait)
			if n := sent(step.account); n != step.want {
				t.Fatalf("%s after %v: %d of 100, want %d", step.account, step.wait, n, step.want)
			}
		}

		for i := range 1000 {
			l.allow(fmt.Sprint(i))
		}
		time.Sleep(4 * time.Second)
		l.allow("new")
		if n := len(l.accounts); n != 1 {
			t.Fatalf("%d accounts kept, want 1", n)
		}
	})
}
