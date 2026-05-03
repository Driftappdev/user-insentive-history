package http

import (
	"net/http"
	"strconv"
	"sync"
	"time"

	"github.com/gin-gonic/gin"
)

type MiddlewareSet struct {
	serviceName string
	limiter     *ipSlidingWindow
}

func NewMiddlewareSet(serviceName string) MiddlewareSet {
	return MiddlewareSet{
		serviceName: serviceName,
		limiter:     newIPSlidingWindow(200, time.Minute),
	}
}

func AccessLog(set MiddlewareSet) gin.HandlerFunc {
	return func(c *gin.Context) {
		start := time.Now()
		c.Next()
		_ = set
		_ = start
	}
}

func Recover(set MiddlewareSet) gin.HandlerFunc {
	return func(c *gin.Context) {
		defer func() {
			if rec := recover(); rec != nil {
				c.AbortWithStatusJSON(http.StatusInternalServerError, gin.H{"error": "internal server error"})
			}
		}()
		_ = set
		c.Next()
	}
}

func RateLimit(set MiddlewareSet) gin.HandlerFunc {
	return func(c *gin.Context) {
		if set.limiter == nil {
			c.Next()
			return
		}
		allowed, retryAfter := set.limiter.allow(clientIP(c))
		if !allowed {
			sec := strconv.Itoa(int(retryAfter.Seconds()))
			if sec == "0" {
				sec = "1"
			}
			c.Header("Retry-After", sec)
			c.AbortWithStatusJSON(http.StatusTooManyRequests, gin.H{"error": "rate limit exceeded"})
			return
		}
		c.Next()
	}
}

type ipSlidingWindow struct {
	mu      sync.Mutex
	limit   int
	window  time.Duration
	entries map[string][]time.Time
}

func newIPSlidingWindow(limit int, window time.Duration) *ipSlidingWindow {
	return &ipSlidingWindow{limit: limit, window: window, entries: make(map[string][]time.Time)}
}

func (l *ipSlidingWindow) allow(key string) (bool, time.Duration) {
	now := time.Now()
	cutoff := now.Add(-l.window)
	l.mu.Lock()
	defer l.mu.Unlock()
	hits := l.entries[key]
	filtered := hits[:0]
	for _, t := range hits {
		if t.After(cutoff) {
			filtered = append(filtered, t)
		}
	}
	if len(filtered) >= l.limit {
		retryAfter := filtered[0].Add(l.window).Sub(now)
		if retryAfter < 0 {
			retryAfter = 0
		}
		l.entries[key] = filtered
		return false, retryAfter
	}
	filtered = append(filtered, now)
	l.entries[key] = filtered
	return true, 0
}

func clientIP(c *gin.Context) string {
	if ip := c.ClientIP(); ip != "" {
		return ip
	}
	return c.Request.RemoteAddr
}
