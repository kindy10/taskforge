-- Atomically move due jobs from `delayed` ZSET into `ready` List.
--
-- KEYS[1]: queue:<name>:delayed  (Redis ZSET scored by execute_at_ms)
-- KEYS[2]: queue:<name>:ready    (Redis List)
-- ARGV[1]: now_ms                (Current Unix timestamp in ms)
-- ARGV[2]: batch_size            (Max jobs to promote per call)

local due = redis.call(
    'ZRANGEBYSCORE', KEYS[1], '-inf', ARGV[1], 'LIMIT', 0, tonumber(ARGV[2])
)

if #due == 0 then
    return {}
end

for _, job_id in ipairs(due) do
    redis.call('ZREM', KEYS[1], job_id)
    redis.call('LPUSH', KEYS[2], job_id)
end

return due