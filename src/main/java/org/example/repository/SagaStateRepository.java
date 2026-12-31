package org.example.repository;

import org.example.model.SagaState;
import org.springframework.data.redis.core.RedisTemplate;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.DefaultRedisScript;
import org.springframework.stereotype.Repository;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.Set;

@Repository
public class SagaStateRepository {

    private static final String KEY_PREFIX = "saga:state:";
    private static final String LOCK_PREFIX = "saga:lock:";
    private static final Duration TTL = Duration.ofDays(7);
    private static final Duration LOCK_TTL = Duration.ofMinutes(5);

    private static final DefaultRedisScript<Long> RELEASE_LOCK_SCRIPT = new DefaultRedisScript<>(
            "if redis.call('get', KEYS[1]) == ARGV[1] then return redis.call('del', KEYS[1]) else return 0 end",
            Long.class);

    private final RedisTemplate<String, SagaState> redisTemplate;
    private final StringRedisTemplate lockRedisTemplate;

    public SagaStateRepository(RedisTemplate<String, SagaState> redisTemplate,
                               StringRedisTemplate lockRedisTemplate) {
        this.redisTemplate = redisTemplate;
        this.lockRedisTemplate = lockRedisTemplate;
    }

    public void save(SagaState state) {
        state.touch();
        redisTemplate.opsForValue().set(KEY_PREFIX + state.getSagaId(), state, TTL);
    }

    public Optional<SagaState> findById(String sagaId) {
        return Optional.ofNullable(redisTemplate.opsForValue().get(KEY_PREFIX + sagaId));
    }

    public List<SagaState> findAllInProgress() {
        return findAllWithStatus(Set.of(SagaState.STATUS_IN_PROGRESS));
    }

    public List<SagaState> findAllUnfinished() {
        return findAllWithStatus(Set.of(SagaState.STATUS_IN_PROGRESS, SagaState.STATUS_COMPENSATING));
    }

    private List<SagaState> findAllWithStatus(Set<String> statuses) {
        Set<String> keys = redisTemplate.keys(KEY_PREFIX + "*");
        List<SagaState> result = new ArrayList<>();
        if (keys == null) {
            return result;
        }
        for (String key : keys) {
            SagaState state = redisTemplate.opsForValue().get(key);
            if (state != null && statuses.contains(state.getStatus())) {
                result.add(state);
            }
        }
        return result;
    }

    public Optional<String> tryLock(String sagaId) {
        String token = java.util.UUID.randomUUID().toString();
        Boolean acquired = lockRedisTemplate.opsForValue()
                .setIfAbsent(LOCK_PREFIX + sagaId, token, LOCK_TTL);
        return Boolean.TRUE.equals(acquired) ? Optional.of(token) : Optional.empty();
    }

    /**
     * Releases a lock only when the caller still owns its token. This prevents a worker whose
     * lease expired from deleting a newer worker's lock.
     */
    public void unlock(String sagaId, String token) {
        if (token == null || token.isBlank()) {
            return;
        }
        lockRedisTemplate.execute(RELEASE_LOCK_SCRIPT, List.of(LOCK_PREFIX + sagaId), token);
    }

    public void delete(String sagaId) {
        redisTemplate.delete(KEY_PREFIX + sagaId);
    }
}