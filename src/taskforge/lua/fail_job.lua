-- Atomically handle a failed job: remove from processing and route to delayed or DLQ.
--
-- KEYS[1]: queue:<name>:processing  (Redis ZSET)
-- KEYS[2]: queue:<name>:delayed     (Redis ZSET)
-- KEYS[3]: queue:<name>:dlq         (Redis List)
-- ARGV[1]: job_id                   (UUID string)
-- ARGV[2]: move_to_dlq              ("1" to send to DLQ, "0" to schedule retry)
-- ARGV[3]: retry_at_ms              (Unix timestamp in ms when retry becomes eligible)

redis.call('ZREM', KEYS[1], ARGV[1])

if ARGV[2] == '1' then
    redis.call('LPUSH', KEYS[3], ARGV[1])
    return 'dlq'
else
    redis.call('ZADD', KEYS[2], ARGV[3], ARGV[1])
    return 'retrying'
end