package edge

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"time"

	"github.com/redis/go-redis/v9"
)

// edgeGateLua runs atomically inside single-threaded Redis in 1 network round-trip:
//  1. Fast-rejects zero-balance tenants (exhausted:{tenant_id}) with 402 before Postgres is touched.
//  2. Refills and consumes 1 token from the tenant's token bucket (using Redis's own clock -> zero skew).
// Returns {allowed (1|0), httpStatus (200|402|429), remainingTokens}.
var edgeGateScript = redis.NewScript(`
local exhausted_key = KEYS[1]
local bucket_key    = KEYS[2]

local capacity      = tonumber(ARGV[1])
local refill_rate   = tonumber(ARGV[2])
local cost          = tonumber(ARGV[3])
local idle_ttl_ms   = tonumber(ARGV[4])

if redis.call("EXISTS", exhausted_key) == 1 then
    return {0, 402, 0}
end

local now = redis.call("TIME")
local now_ms = tonumber(now[1]) * 1000 + math.floor(tonumber(now[2]) / 1000)

local vals = redis.call("HMGET", bucket_key, "tokens", "last_ms")
local tokens = tonumber(vals[1])
local last_ms = tonumber(vals[2])

if tokens == nil or last_ms == nil then
    tokens = capacity
    last_ms = now_ms
else
    local elapsed_sec = math.max(0, (now_ms - last_ms) / 1000.0)
    tokens = math.min(capacity, tokens + elapsed_sec * refill_rate)
    last_ms = now_ms
end

if tokens < cost then
    redis.call("HSET", bucket_key, "tokens", tostring(tokens), "last_ms", tostring(last_ms))
    redis.call("PEXPIRE", bucket_key, idle_ttl_ms)
    return {0, 429, math.floor(tokens)}
end

tokens = tokens - cost
redis.call("HSET", bucket_key, "tokens", tostring(tokens), "last_ms", tostring(last_ms))
redis.call("PEXPIRE", bucket_key, idle_ttl_ms)
return {1, 200, math.floor(tokens)}
`)

// Config controls per-tenant token-bucket limits and cache TTLs.
type Config struct {
	Capacity     float64
	RefillPerSec float64
	ExhaustedTTL time.Duration
	APIKeyTTL    time.Duration
}

// DefaultConfig returns sensible production defaults for the edge gate.
func DefaultConfig() Config {
	return Config{
		Capacity:     100,
		RefillPerSec: 20,
		ExhaustedTTL: 30 * time.Second,
		APIKeyTTL:    60 * time.Second,
	}
}

// Decision is the atomic verdict returned by the Redis Lua edge gate.
type Decision struct {
	Allowed         bool
	StatusCode      int // 200 (OK), 402 (Payment Required), or 429 (Too Many Requests)
	RemainingTokens int64
}

// Gate owns all Redis edge-shield operations (Lua rate-limit/fast-reject + API key cache).
type Gate struct {
	rdb *redis.Client
	cfg Config
}

// New connects to Redis, verifies connectivity with Ping, and returns a Gate.
func New(ctx context.Context, addr string, cfg Config) (*Gate, error) {
	if cfg.Capacity <= 0 {
		cfg.Capacity = DefaultConfig().Capacity
	}
	if cfg.RefillPerSec <= 0 {
		cfg.RefillPerSec = DefaultConfig().RefillPerSec
	}
	if cfg.ExhaustedTTL <= 0 {
		cfg.ExhaustedTTL = DefaultConfig().ExhaustedTTL
	}
	if cfg.APIKeyTTL <= 0 {
		cfg.APIKeyTTL = DefaultConfig().APIKeyTTL
	}

	rdb := redis.NewClient(&redis.Options{Addr: addr})
	if err := rdb.Ping(ctx).Err(); err != nil {
		_ = rdb.Close()
		return nil, fmt.Errorf("ping redis: %w", err)
	}
	return &Gate{rdb: rdb, cfg: cfg}, nil
}

// Close shuts down the Redis client cleanly.
func (g *Gate) Close() error {
	return g.rdb.Close()
}

func exhaustedKey(tenantID string) string { return "exhausted:" + tenantID }
func bucketKey(tenantID string) string    { return "ratelimit:" + tenantID }
func apiKeyCacheKey(hash string) string   { return "apikey:" + hash }

// Check executes the single-round-trip Lua edge gate for a tenant.
func (g *Gate) Check(ctx context.Context, tenantID string) (Decision, error) {
	idleTTL := max(int64(60_000), int64((g.cfg.Capacity/g.cfg.RefillPerSec)*2000))
	raw, err := edgeGateScript.Run(ctx, g.rdb,
		[]string{exhaustedKey(tenantID), bucketKey(tenantID)},
		g.cfg.Capacity,
		g.cfg.RefillPerSec,
		1,
		idleTTL,
	).Int64Slice()
	if err != nil {
		return Decision{}, fmt.Errorf("run edge gate lua script: %w", err)
	}
	if len(raw) != 3 {
		return Decision{}, fmt.Errorf("unexpected lua return length: %d", len(raw))
	}
	return Decision{
		Allowed:         raw[0] == 1,
		StatusCode:      int(raw[1]),
		RemainingTokens: raw[2],
	}, nil
}

// MarkExhausted flags a tenant as zero-balance in Redis so floods fast-reject with 402.
func (g *Gate) MarkExhausted(ctx context.Context, tenantID string) error {
	return g.rdb.Set(ctx, exhaustedKey(tenantID), "1", g.cfg.ExhaustedTTL).Err()
}

// ClearExhausted deletes exhausted:{tenant_id} in Redis.
// INVARIANT: Must ONLY be called AFTER tx.Commit() succeeds on balance-restoring paths.
func (g *Gate) ClearExhausted(ctx context.Context, tenantID string) error {
	return g.rdb.Del(ctx, exhaustedKey(tenantID)).Err()
}

// GetCachedAPIKeyTenant looks up key_hash -> tenant_id in Redis (returns "", false on miss).
func (g *Gate) GetCachedAPIKeyTenant(ctx context.Context, keyHash string) (string, bool, error) {
	val, err := g.rdb.Get(ctx, apiKeyCacheKey(keyHash)).Result()
	if errors.Is(err, redis.Nil) {
		return "", false, nil
	}
	if err != nil {
		return "", false, fmt.Errorf("get cached api key: %w", err)
	}
	return val, true, nil
}

// CacheAPIKeyTenant stores key_hash -> tenant_id in Redis with a short TTL.
func (g *Gate) CacheAPIKeyTenant(ctx context.Context, keyHash, tenantID string) error {
	return g.rdb.Set(ctx, apiKeyCacheKey(keyHash), tenantID, g.cfg.APIKeyTTL).Err()
}

// IsFastRejected402 reports whether a Decision was a zero-balance fast-reject.
func (d Decision) IsFastRejected402() bool {
	return !d.Allowed && d.StatusCode == http.StatusPaymentRequired
}
