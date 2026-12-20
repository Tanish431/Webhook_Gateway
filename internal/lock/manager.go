package lock

import (
	"context"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/redis/go-redis/v9"
)

const (
	keyPrefixLock  = "gw:lock"
	keyPrefixFence = "gw:fence"
	keyReadySet    = "gw:ready"
)

// DefaultTTL is the default lock lifetime. The per-attempt HTTP timeout must
// stay well below it; the worker heartbeat renews the lock during a delivery.
const DefaultTTL = 30 * time.Second

// Manager implements the Redis-backed lock manager:
//
//   - one lock per (destination, ordering key), owned by owner+token, with TTL
//   - one monotonic fencing counter per (destination, ordering key)
//   - a ready-key set the dispatcher fills and workers pop from
//
// Three Lua scripts make acquire, renew and release atomic. Fencing counters
// are only cached in Redis: Acquire takes a floor read from Postgres so a
// Redis restart can never hand out a token lower than one already recorded.
type Manager struct {
	rdb *redis.Client
	ttl time.Duration
}

func NewManager(rdb *redis.Client, ttl time.Duration) *Manager {
	if ttl <= 0 {
		ttl = DefaultTTL
	}
	return &Manager{rdb: rdb, ttl: ttl}
}

func (m *Manager) TTL() time.Duration { return m.ttl }

func lockKey(destID int64, orderingKey string) string {
	return fmt.Sprintf("%s:%d:%s", keyPrefixLock, destID, orderingKey)
}

func fenceKey(destID int64, orderingKey string) string {
	return fmt.Sprintf("%s:%d:%s", keyPrefixFence, destID, orderingKey)
}

func lockValue(owner string, token int64) string {
	return owner + ":" + strconv.FormatInt(token, 10)
}

var (
	// KEYS[1]=lock, KEYS[2]=fence
	// ARGV[1]=owner, ARGV[2]=ttl_ms, ARGV[3]=floor
	// Returns the new fencing token, or 0 if the lock is already held.
	acquireScript = redis.NewScript(`
if redis.call('EXISTS', KEYS[1]) == 1 then
  return 0
end
local current = tonumber(redis.call('GET', KEYS[2]) or '0')
local floor = tonumber(ARGV[3])
if current < floor then
  current = floor
end
local token = current + 1
redis.call('SET', KEYS[2], token)
redis.call('SET', KEYS[1], ARGV[1] .. ':' .. token, 'PX', tonumber(ARGV[2]))
return token
`)

	// KEYS[1]=lock; ARGV[1]=owner:token, ARGV[2]=ttl_ms.
	// Returns 1 only if the caller still owns the lock.
	renewScript = redis.NewScript(`
if redis.call('GET', KEYS[1]) ~= ARGV[1] then
  return 0
end
redis.call('PEXPIRE', KEYS[1], tonumber(ARGV[2]))
return 1
`)

	// KEYS[1]=lock; ARGV[1]=owner:token.
	// Returns 1 only if the caller still owns the lock.
	releaseScript = redis.NewScript(`
if redis.call('GET', KEYS[1]) ~= ARGV[1] then
  return 0
end
redis.call('DEL', KEYS[1])
return 1
`)
)

// Acquire tries to take the lock for (destID, orderingKey). The fencing token
// is strictly greater than both the cached counter and floor, which the caller
// reads from Postgres. It returns ok=false when another owner holds the lock.
func (m *Manager) Acquire(ctx context.Context, destID int64, orderingKey, owner string, floor int64) (token int64, ok bool, err error) {
	res, err := acquireScript.Run(ctx, m.rdb,
		[]string{lockKey(destID, orderingKey), fenceKey(destID, orderingKey)},
		owner, m.ttl.Milliseconds(), floor,
	).Int64()
	if err != nil {
		return 0, false, fmt.Errorf("acquire lock %d/%s: %w", destID, orderingKey, err)
	}
	if res <= 0 {
		return 0, false, nil
	}
	return res, true, nil
}

// Renew extends the lock TTL if the caller still owns it.
func (m *Manager) Renew(ctx context.Context, destID int64, orderingKey, owner string, token int64) (bool, error) {
	res, err := renewScript.Run(ctx, m.rdb,
		[]string{lockKey(destID, orderingKey)},
		lockValue(owner, token), m.ttl.Milliseconds(),
	).Int64()
	if err != nil {
		return false, fmt.Errorf("renew lock %d/%s: %w", destID, orderingKey, err)
	}
	return res == 1, nil
}

// Release drops the lock if the caller still owns it.
func (m *Manager) Release(ctx context.Context, destID int64, orderingKey, owner string, token int64) (bool, error) {
	res, err := releaseScript.Run(ctx, m.rdb,
		[]string{lockKey(destID, orderingKey)},
		lockValue(owner, token),
	).Int64()
	if err != nil {
		return false, fmt.Errorf("release lock %d/%s: %w", destID, orderingKey, err)
	}
	return res == 1, nil
}

// ReadyKey identifies a (destination, ordering key) pair waiting for a worker.
type ReadyKey struct {
	DestinationID int64
	OrderingKey   string
}

func readyMember(destID int64, orderingKey string) string {
	return strconv.FormatInt(destID, 10) + ":" + orderingKey
}

func parseReadyMember(member string) (ReadyKey, bool) {
	dest, key, found := strings.Cut(member, ":")
	if !found || key == "" {
		return ReadyKey{}, false
	}
	id, err := strconv.ParseInt(dest, 10, 64)
	if err != nil {
		return ReadyKey{}, false
	}
	return ReadyKey{DestinationID: id, OrderingKey: key}, true
}

// AddReadyKeys adds keys to the ready-key set (idempotent).
func (m *Manager) AddReadyKeys(ctx context.Context, keys []ReadyKey) error {
	if len(keys) == 0 {
		return nil
	}
	pipe := m.rdb.Pipeline()
	seen := make(map[ReadyKey]struct{}, len(keys))
	for _, k := range keys {
		if _, dup := seen[k]; dup {
			continue
		}
		seen[k] = struct{}{}
		pipe.SAdd(ctx, keyReadySet, readyMember(k.DestinationID, k.OrderingKey))
	}
	if _, err := pipe.Exec(ctx); err != nil {
		return fmt.Errorf("add ready keys: %w", err)
	}
	return nil
}

// PopReadyKey removes and returns one ready key. ok=false when the set is
// empty. The worker re-adds nothing if it fails to acquire the lock; the
// dispatcher's next sweep re-adds the key while it still has due events.
func (m *Manager) PopReadyKey(ctx context.Context) (ReadyKey, bool, error) {
	member, err := m.rdb.SPop(ctx, keyReadySet).Result()
	if err == redis.Nil {
		return ReadyKey{}, false, nil
	}
	if err != nil {
		return ReadyKey{}, false, fmt.Errorf("pop ready key: %w", err)
	}
	k, ok := parseReadyMember(member)
	if !ok {
		return ReadyKey{}, false, nil
	}
	return k, true, nil
}

// ReadyCount returns the number of keys waiting in the ready set.
func (m *Manager) ReadyCount(ctx context.Context) (int64, error) {
	return m.rdb.SCard(ctx, keyReadySet).Result()
}
