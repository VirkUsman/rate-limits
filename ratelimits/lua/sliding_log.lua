-- KEYS[1] zset, ARGV: limit, window_ms, member, cost
local limit = tonumber(ARGV[1])
local window = tonumber(ARGV[2]) * 1000
local member = ARGV[3]

local t = redis.call('TIME')
local now = t[1] * 1000000 + t[2]

redis.call('ZREMRANGEBYSCORE', KEYS[1], '-inf', now - window)
local used = redis.call('ZCARD', KEYS[1])
if used + 1 > limit then
  local oldest = redis.call('ZRANGE', KEYS[1], 0, 0, 'WITHSCORES')
  local wait_us = tonumber(oldest[2]) + window - now
  return {0, 0, math.ceil(wait_us / 1000)}
end
redis.call('ZADD', KEYS[1], now, member)
redis.call('PEXPIRE', KEYS[1], math.ceil(window / 1000))
return {1, limit - used - 1, 0}
