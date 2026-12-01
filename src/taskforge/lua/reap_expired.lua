-- Atomically reclaim jobs whose worker lease has expired and move them back to `ready`.
--
-- KEYS[1]: queue:<name>:processing  (Redis ZSET scored by lease_expires_at_ms)
-- KEYS[2]: queue:<name>:ready       (Redis List - FIFO queue)
-- ARGV[1]: now_ms                   (Current Unix timestamp in ms)
-- ARGV[2]: batch_size               (Max number of expired jobs to reap per call)

local expired = redis.call(
    'ZRANGEBYSCORE', KEYS[1], '-inf', ARGV[1], 'LIMIT', 0, tonumber(ARGV[2])
)

if #expired == 0 then
    return {}
end

for _, job_id in ipairs(expired) do
    -- Remove from processing and push back to ready atomically
    redis.call('ZREM', KEYS[1], job_id)
    redis.call('LPUSH', KEYS[2], job_id)
end

return expired