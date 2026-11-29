-- Extend the lease expiration timestamp for an in-flight job if it is still leased.
--
-- KEYS[1]: queue:<name>:processing  (Redis ZSET of active jobs scored by lease_expires_at_ms)
-- ARGV[1]: job_id                   (UUID string of the job being processed)
-- ARGV[2]: new_lease_expires_at_ms  (Updated Unix timestamp in ms)

-- Only renew if the job is currently present in the processing set
if not redis.call('ZSCORE', KEYS[1], ARGV[1]) then
    return 0
end

-- Update the lease expiration score and confirm renewal
redis.call('ZADD', KEYS[1], ARGV[2], ARGV[1])
return 1