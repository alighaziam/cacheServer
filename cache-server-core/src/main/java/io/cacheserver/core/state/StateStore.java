package io.cacheserver.core.state;
import java.util.Optional;
/** Persistence port; implementations may use Redis, Oracle, or a composite policy. */
public interface StateStore {
 Optional<StateRecord> find(String tenantId, StateCategory category, String key);
 StateRecord create(StateRecord record);
 StateRecord update(StateRecord record, long expectedVersion);
 boolean delete(String tenantId, StateCategory category, String key, long expectedVersion);
}
