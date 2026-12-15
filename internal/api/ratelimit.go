package api

import (
	"context"
	"time"

	"github.com/redis/go-redis/v9"
)

// Token bucket in Redis, as one Lua script so the read-modify-write is atomic
// (Redis runs a script start to finish with nothing interleaved). Keeping the
// bucket in Redis instead of in process memory means every API replica shares
// the same limit for a client.
//
// Each client has a bucket of `capacity` tokens that refills at `rate` per second.
// A request takes one token; with none left it is rejected with 429.
var tokenBucket = redis.NewScript(`
local key      = KEYS[1]
local capacity = tonumber(ARGV[1])
local rate     = tonumber(ARGV[2])
local now      = tonumber(ARGV[3])   -- milliseconds
local b = redis.call('HMGET', key, 'tokens', 'ts')
local tokens = tonumber(b[1]) or capacity
local ts     = tonumber(b[2]) or now
tokens = math.min(capacity, tokens + (now - ts) / 1000 * rate)
local allowed = 0
if tokens >= 1 then
  tokens = tokens - 1
  allowed = 1
end
redis.call('HSET', key, 'tokens', tokens, 'ts', now)
redis.call('PEXPIRE', key, math.ceil(capacity / rate * 1000) + 1000)
local wait = 0
if allowed == 0 then wait = math.ceil((1 - tokens) / rate * 1000) end
return {allowed, math.floor(tokens), wait}
`)

// Limiter applies a token bucket per client key.
type Limiter struct {
	R        *redis.Client
	Capacity float64 // burst size
	Rate     float64 // tokens per second
	Now      func() time.Time
}

// Decision is the outcome for one request.
type Decision struct {
	Allowed    bool
	Remaining  int
	RetryAfter time.Duration
}

// Allow takes a token for key. If Redis is down it fails open: availability of
// the read-only API matters more than strict limiting.
func (l *Limiter) Allow(ctx context.Context, key string) (Decision, error) {
	now := time.Now
	if l.Now != nil {
		now = l.Now
	}
	res, err := tokenBucket.Run(ctx, l.R, []string{"ratelimit:" + key}, l.Capacity, l.Rate, now().UnixMilli()).Int64Slice()
	if err != nil {
		return Decision{Allowed: true}, err
	}
	return Decision{Allowed: res[0] == 1, Remaining: int(res[1]), RetryAfter: time.Duration(res[2]) * time.Millisecond}, nil
}
