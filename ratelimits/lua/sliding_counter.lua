-- KEYS[1] prefix, ARGV: limit, window_ms
-- Weighted estimate: previous window count scaled by how much of it
-- still overlaps the sliding window, plus the current window count.
local limit = tonumber(ARGV[1])
local window = tonumber(ARGV[2])

local t = redis.call('TIME')
local now = t[1] * 1000 + math.floor(t[2] / 1000)
local idx = math.floor(now / window)
local cur_key = KEYS[1] .. ':' .. idx
local prev_key = KEYS[1] .. ':' .. (idx - 1)

local cur = tonumber(redis.call('GET', cur_key) or '0')
local prev = tonumber(redis.call('GET', prev_key) or '0')
local elapsed = (now - idx * window) / window
local estimate = prev * (1 - elapsed) + cur

if estimate + 1 > limit then
  return {0, 0, math.ceil(window * (1 - elapsed))}
end
cur = redis.call('INCR', cur_key)
if cur == 1 then
  redis.call('PEXPIRE', cur_key, window * 2)
end
return {1, math.floor(limit - estimate - 1), 0}
