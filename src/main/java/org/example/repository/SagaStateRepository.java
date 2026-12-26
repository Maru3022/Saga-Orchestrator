package org.example.repository;

import org.example.model.SagaState;
import org.springframework.data.redis.core.RedisTemplate;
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

    private final RedisTemplate<String, SagaState> redisTemplate;

    public SagaStateRepository(RedisTemplate<String, SagaState> redisTemplate) {
        this.redisTemplate = redisTemplate;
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

    public boolean tryLock(String sagaId) {
        SagaState marker = new SagaState();
        marker.setSagaId(sagaId);
        return Boolean.TRUE.equals(redisTemplate.opsForValue().setIfAbsent(LOCK_PREFIX + sagaId, marker, LOCK_TTL));
    }

    public void unlock(String sagaId) {
        redisTemplate.delete(LOCK_PREFIX + sagaId);
    }

    public void delete(String sagaId) {
        redisTemplate.delete(KEY_PREFIX + sagaId);
    }
}