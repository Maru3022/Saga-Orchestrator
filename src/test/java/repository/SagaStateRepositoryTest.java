package repository;

import org.example.model.SagaState;
import org.example.repository.SagaStateRepository;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.data.redis.core.RedisTemplate;
import org.springframework.data.redis.core.ValueOperations;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.RedisScript;

import java.util.List;
import java.util.Optional;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.*;

class SagaStateRepositoryTest {

    private RedisTemplate<String, SagaState> redisTemplate;
    private ValueOperations<String, SagaState> valueOperations;
    private StringRedisTemplate lockRedisTemplate;
    private ValueOperations<String, String> lockValueOperations;
    private SagaStateRepository repository;

    @BeforeEach
    @SuppressWarnings("unchecked")
    void setUp() {
        redisTemplate = mock(RedisTemplate.class);
        valueOperations = mock(ValueOperations.class);
        when(redisTemplate.opsForValue()).thenReturn(valueOperations);
        lockRedisTemplate = mock(StringRedisTemplate.class);
        lockValueOperations = mock(ValueOperations.class);
        when(lockRedisTemplate.opsForValue()).thenReturn(lockValueOperations);
        repository = new SagaStateRepository(redisTemplate, lockRedisTemplate);
    }

    @Test
    void testSave() {
        SagaState state = new SagaState();
        state.setSagaId("saga-123");

        repository.save(state);
        verify(valueOperations, times(1)).set(eq("saga:state:saga-123"), eq(state), any(java.time.Duration.class));
    }

    @Test
    void testFindById() {
        SagaState state = new SagaState();
        state.setSagaId("saga-123");

        when(valueOperations.get("saga:state:saga-123")).thenReturn(state);
        Optional<SagaState> result = repository.findById("saga-123");

        assertTrue(result.isPresent());
        assertEquals("saga-123", result.get().getSagaId());
    }

    @Test
    void testFindAllInProgress() {
        when(redisTemplate.keys("saga:state:*")).thenReturn(Set.of("saga:state:saga-123"));

        SagaState state = new SagaState();
        state.setSagaId("saga-123");
        state.setStatus(SagaState.STATUS_IN_PROGRESS);

        when(valueOperations.get("saga:state:saga-123")).thenReturn(state);
        List<SagaState> result = repository.findAllInProgress();

        assertEquals(1, result.size());
    }


    @Test
    void lockAcquisitionReturnsUniqueOwnerToken() {
        when(lockValueOperations.setIfAbsent(eq("saga:lock:saga-123"), anyString(),
                any(java.time.Duration.class))).thenReturn(true);

        Optional<String> token = repository.tryLock("saga-123");

        assertTrue(token.isPresent());
        assertFalse(token.get().isBlank());
        verify(lockValueOperations).setIfAbsent(eq("saga:lock:saga-123"), eq(token.get()),
                eq(java.time.Duration.ofMinutes(5)));
    }

    @Test
    void lockReleaseUsesAtomicCompareAndDeleteScript() {
        repository.unlock("saga-123", "owner-token");

        var scriptCaptor = org.mockito.ArgumentCaptor.forClass(RedisScript.class);
        verify(lockRedisTemplate).execute(scriptCaptor.capture(), eq(List.of("saga:lock:saga-123")),
                eq("owner-token"));
        assertTrue(scriptCaptor.getValue().getScriptAsString().contains("== ARGV[1]"));
        assertTrue(scriptCaptor.getValue().getScriptAsString().contains("redis.call('del'"));
    }

    @Test
    void testDelete() {
        repository.delete("saga-123");
        verify(redisTemplate, times(1)).delete("saga:state:saga-123");
    }
}