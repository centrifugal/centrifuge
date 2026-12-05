-- Publish a join or leave message without touching presence. Used in Redis
-- Cluster only: the key routes the call to the node of the channel's presence
-- keys, so the message leaves from the same node as those the presence
-- scripts publish, in order with them.
-- KEYS[1] - presence hash key (for routing only, not accessed)
-- ARGV[1] - PUB/SUB channel
-- ARGV[2] - message
return redis.call("publish", ARGV[1], ARGV[2])
