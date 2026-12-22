package lock

import (
	"context"
	"fmt"
	"time"

	"github.com/redis/go-redis/v9"
)

const keyPrefixConc = "gw:conc"

func concKey(destID int64) string {
	return fmt.Sprintf("%s:%d", keyPrefixConc, destID)
}

var (
	// KEYS[1]=conc zset; ARGV[1]=now_ms, ARGV[2]=ttl_ms, ARGV[3]=member, ARGV[4]=cap
	// Returns 1 if the slot was acquired, 0 if the destination is at its cap.
	slotAcquireScript = redis.NewScript(`
local now = tonumber(ARGV[1])
local expiry = now + tonumber(ARGV[2])
redis.call('ZREMRANGEBYSCORE', KEYS[1], '-inf', now)
local existing = redis.call('ZSCORE', KEYS[1], ARGV[3])
if existing then
  redis.call('ZADD', KEYS[1], expiry, ARGV[3])
  redis.call('PEXPIRE', KEYS[1], tonumber(ARGV[2]) * 2)
  return 1
end
if redis.call('ZCARD', KEYS[1]) >= tonumber(ARGV[4]) then
  return 0
end
redis.call('ZADD', KEYS[1], expiry, ARGV[3])
redis.call('PEXPIRE', KEYS[1], tonumber(ARGV[2]) * 2)
return 1
`)

	// KEYS[1]=conc zset; ARGV[1]=now_ms, ARGV[2]=ttl_ms, ARGV[3]=member
	// Returns 1 if the member still holds a live slot.
	slotRenewScript = redis.NewScript(`
local now = tonumber(ARGV[1])
if not redis.call('ZSCORE', KEYS[1], ARGV[3]) then
  return 0
end
if tonumber(redis.call('ZSCORE', KEYS[1], ARGV[3])) <= now then
  return 0
end
redis.call('ZADD', KEYS[1], now + tonumber(ARGV[2]), ARGV[3])
return 1
`)
)

// AcquireSlot counts a concurrency slot for a destination. Slots are members
// of a Redis sorted set scored by expiry time; a dead worker's slot ages out
// automatically. It returns ok=false when cap slots are already in use.
func (m *Manager) AcquireSlot(ctx context.Context, destID int64, member string, cap int, ttl time.Duration) (bool, error) {
	if cap <= 0 {
		cap = 16
	}
	if ttl <= 0 {
		ttl = m.ttl
	}
	now := time.Now().UnixMilli()
	res, err := slotAcquireScript.Run(ctx, m.rdb,
		[]string{concKey(destID)},
		now, ttl.Milliseconds(), member, cap,
	).Int64()
	if err != nil {
		return false, fmt.Errorf("acquire concurrency slot %d: %w", destID, err)
	}
	return res == 1, nil
}

// RenewSlot extends a held concurrency slot during a long delivery.
func (m *Manager) RenewSlot(ctx context.Context, destID int64, member string, ttl time.Duration) (bool, error) {
	if ttl <= 0 {
		ttl = m.ttl
	}
	res, err := slotRenewScript.Run(ctx, m.rdb,
		[]string{concKey(destID)},
		time.Now().UnixMilli(), ttl.Milliseconds(), member,
	).Int64()
	if err != nil {
		return false, fmt.Errorf("renew concurrency slot %d: %w", destID, err)
	}
	return res == 1, nil
}

// ReleaseSlot frees the concurrency slot.
func (m *Manager) ReleaseSlot(ctx context.Context, destID int64, member string) error {
	if err := m.rdb.ZRem(ctx, concKey(destID), member).Err(); err != nil {
		return fmt.Errorf("release concurrency slot %d: %w", destID, err)
	}
	return nil
}

// ActiveSlots returns how many live concurrency slots a destination has.
func (m *Manager) ActiveSlots(ctx context.Context, destID int64) (int, error) {
	now := time.Now().UnixMilli()
	if err := m.rdb.ZRemRangeByScore(ctx, concKey(destID), "-inf", fmt.Sprintf("%d", now)).Err(); err != nil {
		return 0, fmt.Errorf("prune concurrency slots: %w", err)
	}
	n, err := m.rdb.ZCard(ctx, concKey(destID)).Result()
	if err != nil {
		return 0, fmt.Errorf("count concurrency slots: %w", err)
	}
	return int(n), nil
}
