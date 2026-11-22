-- KEYS[1] zset, ARGV: lease_id. Returns 1 if the lease was still held.
return redis.call('ZREM', KEYS[1], ARGV[1])
