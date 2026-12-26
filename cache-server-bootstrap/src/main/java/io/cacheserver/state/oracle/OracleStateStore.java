package io.cacheserver.state.oracle;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.cacheserver.core.state.StateCategory;
import io.cacheserver.core.state.StateRecord;
import io.cacheserver.core.state.StateStore;
import io.cacheserver.core.state.StateVersionConflictException;
import java.sql.Timestamp;
import java.time.Instant;
import java.util.Optional;
import java.util.concurrent.CompletionStage;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.RowMapper;
import org.springframework.stereotype.Repository;
import org.springframework.transaction.support.TransactionTemplate;
import reactor.core.publisher.Mono;
import reactor.core.scheduler.Schedulers;

@Repository
public class OracleStateStore implements StateStore {
    private static final String SELECT_STATE = """
        SELECT V.PAYLOAD
          FROM CS_STATE_METADATA M
          JOIN CS_STATE_VALUE V
            ON V.TENANT_ID = M.TENANT_ID
           AND V.STATE_CATEGORY = M.STATE_CATEGORY
           AND V.STATE_KEY = M.STATE_KEY
         WHERE M.TENANT_ID = ? AND M.STATE_CATEGORY = ? AND M.STATE_KEY = ?
        """;

    private final JdbcTemplate jdbc;
    private final TransactionTemplate transactions;
    private final ObjectMapper objectMapper;

    public OracleStateStore(JdbcTemplate jdbc, TransactionTemplate transactions, ObjectMapper objectMapper) {
        this.jdbc = jdbc;
        this.transactions = transactions;
        this.objectMapper = objectMapper;
    }

    @Override
    public CompletionStage<Optional<StateRecord>> find(String tenantId, StateCategory category, String key) {
        return Mono.fromCallable(() -> jdbc.query(SELECT_STATE,
                        (rs, row) -> deserialize(rs.getString("PAYLOAD")),
                        tenantId, category.name(), key).stream().findFirst())
                .subscribeOn(Schedulers.boundedElastic()).toFuture();
    }

    @Override
    public CompletionStage<StateRecord> create(StateRecord record) {
        return Mono.fromCallable(() -> transactions.execute(status -> {
                    if (record.version() != 0) throw new IllegalArgumentException("A new state record must start at version 0");
                    jdbc.update("""
                        INSERT INTO CS_STATE_METADATA
                          (TENANT_ID, STATE_CATEGORY, STATE_KEY, STATE_VERSION, STORAGE_TIER, EXPIRES_AT)
                        VALUES (?, ?, ?, 0, 'ORACLE', ?)
                        """, record.tenantId(), record.category().name(), record.key(), timestamp(record.expiresAt()));
                    jdbc.update("""
                        INSERT INTO CS_STATE_VALUE (TENANT_ID, STATE_CATEGORY, STATE_KEY, PAYLOAD)
                        VALUES (?, ?, ?, ?)
                        """, record.tenantId(), record.category().name(), record.key(), serialize(record));
                    return record;
                }))
                .subscribeOn(Schedulers.boundedElastic()).toFuture();
    }

    @Override
    public CompletionStage<StateRecord> update(StateRecord record, long expectedVersion) {
        return Mono.fromCallable(() -> transactions.execute(status -> {
                    if (record.version() != expectedVersion + 1)
                        throw new IllegalArgumentException("Updated record version must equal expectedVersion + 1");
                    int changed = jdbc.update("""
                        UPDATE CS_STATE_METADATA
                           SET STATE_VERSION = STATE_VERSION + 1, UPDATED_AT = SYSTIMESTAMP, EXPIRES_AT = ?
                         WHERE TENANT_ID = ? AND STATE_CATEGORY = ? AND STATE_KEY = ? AND STATE_VERSION = ?
                        """, timestamp(record.expiresAt()), record.tenantId(), record.category().name(), record.key(), expectedVersion);
                    if (changed == 0) {
                        long actual = currentVersion(record);
                        throw new StateVersionConflictException(expectedVersion, actual);
                    }
                    int payloadChanged = jdbc.update("""
                        UPDATE CS_STATE_VALUE SET PAYLOAD = ?, UPDATED_AT = SYSTIMESTAMP
                         WHERE TENANT_ID = ? AND STATE_CATEGORY = ? AND STATE_KEY = ?
                        """, serialize(record), record.tenantId(), record.category().name(), record.key());
                    if (payloadChanged == 0) throw new IllegalStateException("State metadata exists without a payload");
                    return record;
                }))
                .subscribeOn(Schedulers.boundedElastic()).toFuture();
    }

    @Override
    public CompletionStage<Boolean> delete(String tenantId, StateCategory category, String key, long expectedVersion) {
        return Mono.fromCallable(() -> transactions.execute(status -> {
                    int deleted = jdbc.update("""
                        DELETE FROM CS_STATE_METADATA
                         WHERE TENANT_ID = ? AND STATE_CATEGORY = ? AND STATE_KEY = ? AND STATE_VERSION = ?
                        """, tenantId, category.name(), key, expectedVersion);
                    if (deleted == 1) return true;
                    Optional<Long> actual = jdbc.query("""
                        SELECT STATE_VERSION FROM CS_STATE_METADATA
                         WHERE TENANT_ID = ? AND STATE_CATEGORY = ? AND STATE_KEY = ?
                        """, rs -> rs.next() ? Optional.of(rs.getLong(1)) : Optional.empty(),
                            tenantId, category.name(), key);
                    if (actual.isPresent()) throw new StateVersionConflictException(expectedVersion, actual.get());
                    return false;
                }))
                .subscribeOn(Schedulers.boundedElastic()).toFuture();
    }

    private long currentVersion(StateRecord record) {
        return jdbc.query("""
            SELECT STATE_VERSION FROM CS_STATE_METADATA
             WHERE TENANT_ID = ? AND STATE_CATEGORY = ? AND STATE_KEY = ?
            """, rs -> rs.next() ? rs.getLong(1) : -1L,
                record.tenantId(), record.category().name(), record.key());
    }

    private String serialize(StateRecord record) {
        try { return objectMapper.writeValueAsString(record); }
        catch (JsonProcessingException e) { throw new IllegalStateException("Cannot serialize state record", e); }
    }

    private StateRecord deserialize(String payload) {
        try { return objectMapper.readValue(payload, StateRecord.class); }
        catch (JsonProcessingException e) { throw new IllegalStateException("Stored state payload is invalid", e); }
    }

    private static Timestamp timestamp(Instant value) {
        return value == null ? null : Timestamp.from(value);
    }
}
