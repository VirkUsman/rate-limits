-- KEYS[1] prefix, ARGV: limit, window_ms, cost
local limit = tonumber(ARGV[1])
local window = tonumber(ARGV[2])
local cost = tonumber(ARGV[3])

local t = redis.call('TIME')
local now = t[1] * 1000 + math.floor(t[2] / 1000)
local idx = math.floor(now / window)
local key = KEYS[1] .. ':' .. idx

local used = tonumber(redis.call('GET', key) or '0')
if used + cost > limit then
  return {0, 0, (idx + 1) * window - now}
end
used = redis.call('INCRBY', key, cost)
if used == cost then
  redis.call('PEXPIRE', key, window)
end
return {1, limit - used, 0}
