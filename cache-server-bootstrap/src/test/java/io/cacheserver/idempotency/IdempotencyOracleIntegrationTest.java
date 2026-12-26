package io.cacheserver.idempotency;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.assertThrows;

import com.fasterxml.jackson.databind.ObjectMapper;
import java.time.Duration;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import javax.sql.DataSource;
import org.flywaydb.core.Flyway;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import org.springframework.transaction.support.TransactionTemplate;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.utility.DockerImageName;
import org.testcontainers.containers.wait.strategy.Wait;
import io.cacheserver.outbox.OutboxService;

@Testcontainers(disabledWithoutDocker = true)
class IdempotencyOracleIntegrationTest {
    private static final String TENANT = "tenant-it";

    @Container
    private static final GenericContainer<?> ORACLE =
            new GenericContainer<>(DockerImageName.parse("gvenzl/oracle-free:23-slim-faststart"))
                    .withEnv("ORACLE_PASSWORD", "TestPassword123")
                    .withEnv("APP_USER", "cacheserver")
                    .withEnv("APP_USER_PASSWORD", "TestPassword123")
                    .withExposedPorts(1521)
                    .waitingFor(Wait.forLogMessage(".*DATABASE IS READY TO USE!.*\\n", 1)
                            .withStartupTimeout(Duration.ofMinutes(6)));

    private static JdbcTemplate jdbc;
    private static TransactionTemplate transactions;
    private static OutboxService outbox;

    @BeforeAll
    static void initializeOracleSchema() {
        DataSource dataSource = new DriverManagerDataSource(
                "jdbc:oracle:thin:@//" + ORACLE.getHost() + ":" + ORACLE.getMappedPort(1521) + "/FREEPDB1",
                "cacheserver", "TestPassword123");
        ((DriverManagerDataSource) dataSource).setDriverClassName("oracle.jdbc.OracleDriver");
        Flyway.configure().dataSource(dataSource).locations("classpath:db/migration/oracle").load().migrate();
        jdbc = new JdbcTemplate(dataSource);
        transactions = new TransactionTemplate(new DataSourceTransactionManager(dataSource));
        jdbc.update("INSERT INTO CS_TENANT (TENANT_ID, TENANT_NAME, STATUS) VALUES (?, ?, 'ACTIVE')",
                TENANT, "Integration Test Tenant");
        jdbc.execute("""
            CREATE TABLE CS_TEST_BUSINESS (
                BUSINESS_ID VARCHAR2(100 CHAR) PRIMARY KEY,
                BUSINESS_VALUE VARCHAR2(200 CHAR) NOT NULL
            )
            """);
        outbox = new OutboxService(jdbc, transactions, new ObjectMapper());
    }

    @BeforeEach
    void cleanTables() {
        jdbc.update("DELETE FROM CS_OUTBOX_EVENT WHERE TENANT_ID = ?", TENANT);
        jdbc.update("DELETE FROM CS_IDEMPOTENCY WHERE TENANT_ID = ?", TENANT);
        jdbc.update("DELETE FROM CS_TEST_BUSINESS");
    }

    @Test
    void rollsBackBusinessAndOutboxTogetherThenReclaimsExpiredReservation() throws Exception {
        IdempotencyService service = service(Duration.ofSeconds(1));

        assertThrows(IllegalStateException.class, () -> service.executeOnce(
                TENANT, "rollback-key", "request-hash", () -> {
                    jdbc.update("INSERT INTO CS_TEST_BUSINESS (BUSINESS_ID, BUSINESS_VALUE) VALUES (?, ?)",
                            "business-1", "must rollback");
                    outbox.append(TENANT, "ORDER", "business-1", "ORDER_CREATED",
                            Map.of("orderId", "business-1"), "rollback-event");
                    throw new IllegalStateException("simulated failure");
                }));

        assertEquals(0, count("SELECT COUNT(*) FROM CS_TEST_BUSINESS"));
        assertEquals(0, count("SELECT COUNT(*) FROM CS_OUTBOX_EVENT WHERE TENANT_ID = '" + TENANT + "'"));
        assertEquals("IN_PROGRESS", jdbc.queryForObject(
                "SELECT STATUS FROM CS_IDEMPOTENCY WHERE TENANT_ID = ? AND IDEMPOTENCY_KEY = ?",
                String.class, TENANT, "rollback-key"));

        Thread.sleep(1_200);
        IdempotencyService.Execution<String> retried = service.executeOnce(
                TENANT, "rollback-key", "request-hash", () -> {
                    jdbc.update("INSERT INTO CS_TEST_BUSINESS (BUSINESS_ID, BUSINESS_VALUE) VALUES (?, ?)",
                            "business-1", "committed");
                    outbox.append(TENANT, "ORDER", "business-1", "ORDER_CREATED",
                            Map.of("orderId", "business-1"), "retry-event");
                    return new IdempotencyService.TransactionalResponse<>(
                            "created", 201, "business-1", "{\"id\":\"business-1\"}");
                });

        assertFalse(retried.replayed());
        assertEquals("COMPLETED", retried.reservation().status().name());
        assertEquals(1, count("SELECT COUNT(*) FROM CS_TEST_BUSINESS"));
        assertEquals(1, count("SELECT COUNT(*) FROM CS_OUTBOX_EVENT WHERE TENANT_ID = '" + TENANT + "'"));
    }

    @Test
    void completedRequestReplaysWithoutExecutingCallbackAgain() {
        IdempotencyService service = service(Duration.ofSeconds(5));
        AtomicInteger callbackCalls = new AtomicInteger();

        service.executeOnce(TENANT, "replay-key", "same-hash", () -> {
            callbackCalls.incrementAndGet();
            return new IdempotencyService.TransactionalResponse<>("first", 200, "ref-1", "{\"ok\":true}");
        });
        IdempotencyService.Execution<String> replay = service.executeOnce(
                TENANT, "replay-key", "same-hash", () -> {
                    callbackCalls.incrementAndGet();
                    return new IdempotencyService.TransactionalResponse<>("second", 200, "ref-2", "{}");
                });

        assertTrue(replay.replayed());
        assertEquals(1, callbackCalls.get());
        assertEquals("{\"ok\":true}", replay.reservation().responsePayload());
    }

    @Test
    void expiredLeaseCannotBeReclaimedWhileOriginalBusinessTransactionHoldsRowLock() throws Exception {
        IdempotencyService service = service(Duration.ofSeconds(1));
        ExecutorService executor = Executors.newFixedThreadPool(2);
        CountDownLatch callbackEntered = new CountDownLatch(1);
        CountDownLatch releaseCallback = new CountDownLatch(1);
        AtomicInteger secondCallbackCalls = new AtomicInteger();

        try {
            Future<IdempotencyService.Execution<String>> first = executor.submit(() ->
                    service.executeOnce(TENANT, "concurrent-key", "same-hash", () -> {
                        callbackEntered.countDown();
                        if (!releaseCallback.await(10, TimeUnit.SECONDS)) {
                            throw new IllegalStateException("test timed out waiting to release callback");
                        }
                        jdbc.update("INSERT INTO CS_TEST_BUSINESS (BUSINESS_ID, BUSINESS_VALUE) VALUES (?, ?)",
                                "concurrent-business", "one writer");
                        return new IdempotencyService.TransactionalResponse<>("first", 201, "ref", "{}");
                    }));

            assertTrue(callbackEntered.await(10, TimeUnit.SECONDS));
            Thread.sleep(1_200);
            Future<IdempotencyService.Execution<String>> second = executor.submit(() ->
                    service.executeOnce(TENANT, "concurrent-key", "same-hash", () -> {
                        secondCallbackCalls.incrementAndGet();
                        return new IdempotencyService.TransactionalResponse<>("second", 201, "other", "{}");
                    }));

            Thread.sleep(300);
            assertFalse(second.isDone(), "reclaim must wait for the active transaction row lock");
            releaseCallback.countDown();

            assertFalse(first.get(15, TimeUnit.SECONDS).replayed());
            IdempotencyService.Execution<String> secondResult = second.get(15, TimeUnit.SECONDS);
            assertTrue(secondResult.replayed());
            assertEquals(0, secondCallbackCalls.get());
            assertEquals(1, count("SELECT COUNT(*) FROM CS_TEST_BUSINESS"));
        } finally {
            releaseCallback.countDown();
            executor.shutdownNow();
        }
    }

    private static IdempotencyService service(Duration lease) {
        return new IdempotencyService(jdbc, transactions, Duration.ofMinutes(10), lease);
    }

    private static int count(String sql) {
        return jdbc.queryForObject(sql, Integer.class);
    }
}
