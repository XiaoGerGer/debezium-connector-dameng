/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.dameng;

import static org.assertj.core.api.Assertions.assertThat;

import java.math.BigInteger;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.sql.Connection;
import java.time.Duration;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.Base64;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;

import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.awaitility.Awaitility;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.slf4j.LoggerFactory;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;

/**
 * Deployment regression for the packaged plugin in a real distributed Connect
 * worker. Kafka owns schema history and offsets; a replacement worker has no local
 * state from its predecessor. Delivery assertions allow at-least-once duplicates.
 */
class DamengKafkaConnectIT {
    private static final ObjectMapper JSON = new ObjectMapper();
    private static final HttpClient HTTP = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(10)).build();
    private static final Duration TIMEOUT = Duration.ofMinutes(2);
    private static final String CONNECTOR_CLASS = "io.debezium.connector.dameng.DamengConnector";

    private final String suffix = UUID.randomUUID().toString().replace("-", "").substring(0, 12);
    private final String connectorName = "dameng-connect-" + suffix;
    private final String prefix = "dameng_" + suffix;
    private final String table = "DBZ_CONNECT_" + suffix.toUpperCase();
    private final String topic = prefix + ".SYSDBA." + table;
    private final String historyTopic = prefix + ".history";
    private final Map<String, ExpectedChange> knownEvents = new HashMap<>();
    private final Map<String, EventPosition> deliveredPositions = new HashMap<>();
    private final Map<EventPosition, String> deliveredChanges = new HashMap<>();
    private int repeatedDeliveries;
    private long latestCommitLsn;

    @Test
    void shouldResumeIncrementalPrimaryCaptureAfterWorkerKillAndDatabaseTakeover() throws Exception {
        try (var pair = new DamengPrimaryStandbyEnvironment();
                var environment = new DamengKafkaConnectEnvironment(1, pair.network())) {
            pair.start();
            environment.startKafka();
            try (var consumer = consumer(environment, topic)) {
                final JsonNode oldOffset;
                final long victimXid;
                try (var writer = pair.primaryConnection(); var victim = pair.primaryConnection()) {
                    writer.setAutoCommit(false);
                    victim.setAutoCommit(false);
                    execute(writer, "CREATE TABLE " + qualifiedTable() + " (ID INT PRIMARY KEY, LABEL VARCHAR(100))");
                    insert(writer, 1, "snapshot");
                    writer.commit();
                    registerConnector(environment, Map.of("database.hosts", pair.internalEndpoints(),
                            "database.password", DamengPrimaryStandbyEnvironment.PASSWORD, "log.mining.transaction.strategy", "incremental",
                            "retriable.restart.connector.wait.ms", "1000"));
                    awaitRunning(environment);
                    awaitChanges(consumer, true, change("r", 1, null, "snapshot"));

                    insert(victim, 99, "uncommitted at crash");
                    victimXid = scalar(victim, "SELECT TRX_ID FROM V$SESSIONS WHERE SESS_ID=SESSID()");
                    insert(writer, 2, "before worker kill");
                    writer.commit();
                    awaitChanges(consumer, false, change("c", 2, null, "before worker kill"));
                    oldOffset = awaitKafkaOffset(environment, latestCommitLsn);
                    assertThat(oldOffset.path("lsn").asLong()).isLessThan(latestCommitLsn);
                    assertThat(oldOffset.path("primary_open_guid").asText()).isNotBlank();
                    assertThat(oldOffset.path("permanent_magic").asLong()).isNotZero();

                    environment.killWorker();
                    insert(writer, 3, "committed with worker offline");
                    writer.commit();
                    try (var standby = pair.connection(1)) {
                        Awaitility.await("the standby applied the offline commit before the primary fails").atMost(TIMEOUT)
                                .until(() -> scalar(standby, "SELECT COUNT(*) FROM " + qualifiedTable() + " WHERE ID=3") == 1);
                    }
                    pair.killPrimaryAndTakeover();
                }
                try (var successor = pair.primaryConnection()) {
                    final long victimStart = scalar(successor, "SELECT BEGIN_LSN FROM V$RECV_ROLLBACK_TRX WHERE TRX_ID=" + victimXid);
                    assertThat(victimStart).isGreaterThanOrEqualTo(oldOffset.path("lsn").asLong());
                    assertThat(scalar(successor, "SELECT COUNT(*) FROM " + qualifiedTable() + " WHERE ID=3")).isOne();
                    assertThat(scalar(successor, "SELECT COUNT(*) FROM " + qualifiedTable() + " WHERE ID=99")).isZero();
                    insert(successor, 4, "on successor");
                    environment.startWorker();
                    awaitRunning(environment);
                    awaitChanges(consumer, false, change("c", 3, null, "committed with worker offline"), change("c", 4, null, "on successor"));
                    insert(successor, 5, "after recovery sample");
                    awaitChanges(consumer, false, change("c", 5, null, "after recovery sample"));
                    awaitFreshHeartbeat(environment);
                    stopTask(environment);
                    final var newOffset = latestStoppedOffset(environment, latestCommitLsn);
                    assertThat(newOffset.path("lsn").asLong()).as("the recovered transaction no longer pins replay").isGreaterThan(victimStart);
                    assertThat(newOffset.path("permanent_magic")).isEqualTo(oldOffset.path("permanent_magic"));
                    assertThat(newOffset.path("primary_open_guid").asText()).isNotBlank().isNotEqualTo(oldOffset.path("primary_open_guid").asText());
                    assertThat(newOffset.path("database_magic")).isNotEqualTo(oldOffset.path("database_magic"));
                    LoggerFactory.getLogger(getClass()).info("Kafka takeover verified: xid={}, beginLsn={}, oldOffset={}, newOffset={}",
                            victimXid, victimStart, oldOffset, newOffset);
                    assertOnlyKnownReplays(consumer);
                }
            }
        }
    }

    @Test
    void shouldRecoverPackagedConnectorAfterTaskRestartAndWorkerKill() throws Exception {
        try (var environment = new DamengKafkaConnectEnvironment()) {
            environment.start();
            assertPluginIsLoaded(environment);
            try (var database = environment.databaseConnection();
                    var consumer = consumer(environment, topic)) {
                execute(database, "CREATE TABLE " + qualifiedTable() + " (ID INT PRIMARY KEY, LABEL VARCHAR(100))");
                execute(database, "INSERT INTO " + qualifiedTable() + " VALUES(1,'snapshot')");
                database.commit();
                registerConnector(environment);
                awaitRunning(environment);

                awaitChanges(consumer, true, change("r", 1, null, "snapshot"));
                execute(database, "INSERT INTO " + qualifiedTable() + " VALUES(2,'streamed')");
                execute(database, "UPDATE " + qualifiedTable() + " SET LABEL='before restart' WHERE ID=1");
                database.commit();
                awaitChanges(consumer, false, change("c", 2, null, "streamed"), change("u", 1, "snapshot", "before restart"));
                awaitKafkaHistory(environment);
                awaitKafkaOffset(environment, latestCommitLsn);

                // Observe the stopped state before resuming, so the assertion
                // cannot accidentally see the old RUNNING state of a pending restart.
                stopTask(environment);
                resumeTask(environment);
                execute(database, "INSERT INTO " + qualifiedTable() + " VALUES(3,'after task restart')");
                database.commit();
                awaitChanges(consumer, false, change("c", 3, null, "after task restart"));
                awaitKafkaOffset(environment, latestCommitLsn);

                // Kill only our worker. The broker and database remain available.
                // Replacing the container also removes every local worker file.
                environment.killWorker();
                execute(database, "ALTER TABLE " + qualifiedTable() + " ADD EXTRA VARCHAR(40)");
                execute(database, "UPDATE " + qualifiedTable() + " SET LABEL='while stopped', EXTRA='recovered DDL' WHERE ID=2");
                execute(database, "DELETE FROM " + qualifiedTable() + " WHERE ID=1");
                execute(database, "INSERT INTO " + qualifiedTable() + " VALUES(4,'while worker stopped','offline insert')");
                database.commit();
                environment.startWorker();
                assertPluginIsLoaded(environment);
                // Do not register again: the new worker must recover its config,
                // source offset and schema history from the existing Kafka topics.
                awaitRunning(environment);
                awaitChanges(consumer, false,
                        new ExpectedChange("u", 2, "streamed", "while stopped", null, "recovered DDL"),
                        change("d", 1, "before restart", null),
                        new ExpectedChange("c", 4, null, "while worker stopped", null, "offline insert"));
                execute(database, "INSERT INTO " + qualifiedTable() + " VALUES(5,'after replacement','live insert')");
                database.commit();
                awaitChanges(consumer, false, new ExpectedChange("c", 5, null, "after replacement", null, "live insert"));
                awaitKafkaOffset(environment, latestCommitLsn);
                assertOnlyKnownReplays(consumer);
                awaitRunning(environment);
            }
        }
    }

    @ParameterizedTest
    @ValueSource(strings = { "reread", "incremental" })
    void shouldRecoverEveryRowAfterWorkerKillDuringTransactionPublication(String strategy) throws Exception {
        final int transactionRows = 3_000;
        final int allowedSends = 8;
        try (var environment = new DamengKafkaConnectEnvironment()) {
            environment.start();
            try (var database = environment.databaseConnection();
                    var consumer = consumer(environment, topic)) {
                execute(database, "CREATE TABLE " + qualifiedTable() + " (ID INT PRIMARY KEY, LABEL VARCHAR(100))");
                execute(database, "INSERT INTO " + qualifiedTable() + " VALUES(1,'snapshot')");
                database.commit();
                registerConnector(environment, Map.of("log.mining.transaction.strategy", strategy));
                awaitRunning(environment);
                awaitChanges(consumer, true, change("r", 1, null, "snapshot"));

                execute(database, "INSERT INTO " + qualifiedTable() + " VALUES(2,'durable baseline')");
                database.commit();
                awaitChanges(consumer, false, change("c", 2, null, "durable baseline"));
                awaitKafkaHistory(environment);
                awaitKafkaOffset(environment, latestCommitLsn);
                final var baselineEndOffsets = consumer.endOffsets(consumer.assignment());
                assertThat(baselineEndOffsets).hasSize(1);

                environment.killWorker();
                environment.startGatedWorker(topic, allowedSends);
                awaitRunning(environment);

                final List<ExpectedChange> transaction = new ArrayList<>();
                try (var statement = database.prepareStatement("INSERT INTO " + qualifiedTable() + " VALUES(?,?)")) {
                    for (int row = 0; row < transactionRows; row++) {
                        final int id = row + 100;
                        final var expected = change("c", id, null, "committed transaction row " + id);
                        transaction.add(expected);
                        knownEvents.put(expected.signature(), expected);
                        statement.setInt(1, id);
                        statement.setString(2, expected.afterLabel());
                        statement.addBatch();
                    }
                    assertThat(statement.executeBatch()).hasSize(transactionRows);
                }
                database.commit();

                // Gate producer send number nine, after the database has committed
                // the whole transaction. The I/O thread can acknowledge earlier
                // sends, but the worker cannot publish the remaining rows.
                environment.awaitWorkerSendGate();
                final Set<String> deliveredBeforeKill = new HashSet<>();
                final long deadline = System.nanoTime() + TIMEOUT.toNanos();
                while (deliveredBeforeKill.isEmpty() && System.nanoTime() < deadline) {
                    for (var record : consumer.poll(Duration.ofMillis(200))) {
                        final var signature = assertChange(record, false);
                        if (knownEvents.get(signature).id() >= 100) {
                            deliveredBeforeKill.add(signature);
                        }
                    }
                }
                assertThat(deliveredBeforeKill).as("a committed transaction is only partly visible in Kafka before SIGKILL")
                        .isNotEmpty().hasSizeLessThan(transactionRows);
                environment.killWorker();
                final var interruptedEndOffsets = consumer.endOffsets(consumer.assignment());
                final long publishedRows = interruptedEndOffsets.entrySet().stream()
                        .mapToLong(entry -> entry.getValue() - baselineEndOffsets.get(entry.getKey())).sum();
                assertThat(publishedRows).as("broker offsets prove the worker was killed before the full transaction was published")
                        .isBetween(1L, (long) allowedSends);

                // A fresh worker has no gate and no previous local files. Any
                // intermediate source offsets already flushed are legitimate;
                // together, pre-crash delivery and replay must contain every row.
                environment.startWorker();
                assertPluginIsLoaded(environment);
                awaitRunning(environment);
                awaitChanges(consumer, false, transaction.stream()
                        .filter(expected -> !deliveredBeforeKill.contains(expected.signature()))
                        .toArray(ExpectedChange[]::new));

                execute(database, "INSERT INTO " + qualifiedTable() + " VALUES(10000,'after interrupted transaction')");
                database.commit();
                awaitChanges(consumer, false, change("c", 10000, null, "after interrupted transaction"));
                awaitKafkaOffset(environment, latestCommitLsn);
                assertOnlyKnownReplays(consumer);
                awaitRunning(environment);
                System.out.println("Partial worker delivery strategy=" + strategy + " recordsBeforeKill=" + publishedRows
                        + " distinctStreamingEvents=" + deliveredPositions.size() + " repeatedDeliveries=" + repeatedDeliveries);
            }
        }
    }

    @Test
    void shouldResumeExistingKafkaOffsetsAcrossStrategyChanges() throws Exception {
        try (var environment = new DamengKafkaConnectEnvironment()) {
            environment.start();
            try (var tx = environment.databaseConnection(); var control = environment.databaseConnection(); var consumer = consumer(environment, topic)) {
                execute(control, "CREATE TABLE " + qualifiedTable() + " (ID INT PRIMARY KEY, LABEL VARCHAR(100))");
                insert(control, 1, "snapshot");
                control.commit();
                registerConnector(environment);
                awaitRunning(environment);
                awaitChanges(consumer, true, change("r", 1, null, "snapshot"));
                insert(tx, 10, "open during upgrade");
                insert(control, 2, "default checkpoint");
                control.commit();
                awaitChanges(consumer, false, change("c", 2, null, "default checkpoint"));
                final var legacy = awaitKafkaOffset(environment, latestCommitLsn);
                assertThat(legacy.has("startup_count")).isFalse();
                stopTask(environment);
                tx.commit();
                changeStoppedStrategy(environment, "incremental");
                resumeTask(environment);
                awaitChanges(consumer, false, change("c", 10, null, "open during upgrade"));
                final var upgraded = awaitKafkaOffset(environment, latestCommitLsn);
                assertThat(upgraded.path("startup_count").asLong()).isEqualTo(scalar(control, "SELECT STARTUP_COUNT FROM V$DATABASE"));
                insert(tx, 11, "open during fallback");
                insert(control, 3, "incremental checkpoint");
                control.commit();
                awaitChanges(consumer, false, change("c", 3, null, "incremental checkpoint"));
                awaitKafkaOffset(environment, latestCommitLsn);
                stopTask(environment);
                tx.commit();
                changeStoppedStrategy(environment, "reread");
                resumeTask(environment);
                awaitChanges(consumer, false, change("c", 11, null, "open during fallback"));
                awaitKafkaOffset(environment, latestCommitLsn);
                assertOnlyKnownReplays(consumer);
            }
        }
    }

    private void changeStoppedStrategy(DamengKafkaConnectEnvironment environment, String strategy) throws Exception {
        final String path = "/connectors/" + connectorName + "/config";
        final var existing = request(environment, "GET", path, null);
        assertThat(existing.statusCode()).isEqualTo(200);
        final var config = (ObjectNode) JSON.readTree(existing.body());
        config.put("log.mining.transaction.strategy", strategy);
        final var changed = request(environment, "PUT", path, config.toString());
        assertThat(changed.statusCode()).as(changed.body()).isEqualTo(200);
    }

    @ParameterizedTest
    @ValueSource(booleans = { false, true })
    void shouldRecoverUsingOnlyRollbackEvidenceFromCurrentDatabaseStartup(boolean missFirstRecovery) throws Exception {
        try (var environment = new DamengKafkaConnectEnvironment()) {
            environment.start();
            try (var consumer = consumer(environment, topic)) {
                final long lostXid;
                final long lostStart;
                final long firstStartup;
                try (var a = environment.databaseConnection(); var b = environment.databaseConnection(); var control = environment.databaseConnection()) {
                    execute(control, "CREATE TABLE " + qualifiedTable() + " (ID INT PRIMARY KEY, LABEL VARCHAR(100))");
                    insert(control, 1, "snapshot");
                    control.commit();
                    registerConnector(environment, Map.of("log.mining.transaction.strategy", "incremental", "log.mining.window.strategy", "fixed",
                            "log.mining.batch.size", "24"));
                    awaitRunning(environment);
                    awaitChanges(consumer, true, change("r", 1, null, "snapshot"));

                    firstStartup = scalar(control, "SELECT STARTUP_COUNT FROM V$DATABASE");
                    final long beforeA = scalar(control, "SELECT CUR_LSN FROM V$RLOG");
                    insert(a, 10, "offline commit");
                    insert(b, 20, "lost on crash");
                    final String ownTransaction = " FROM V$TRX WHERE ID=(SELECT TRX_ID FROM V$SESSIONS WHERE SESS_ID=SESSID())";
                    lostXid = scalar(b, "SELECT ID" + ownTransaction);
                    final long xidA = scalar(a, "SELECT ID" + ownTransaction);
                    insert(control, 2, "before stop");
                    control.commit();
                    awaitChanges(consumer, false, change("c", 2, null, "before stop"));
                    final var durable = awaitKafkaOffset(environment, latestCommitLsn);
                    final Map<Long, Long> starts = trueStarts(environment, beforeA, latestCommitLsn);
                    assertThat(starts).containsKeys(xidA, lostXid);
                    lostStart = starts.get(lostXid);
                    assertThat(durable.path("lsn").asLong()).isLessThanOrEqualTo(starts.get(xidA));
                    assertThat(durable.path("startup_count").asLong()).isEqualTo(firstStartup);

                    stopTask(environment);
                    a.commit();
                    environment.crashDatabase();
                }
                final var exactEvidence = "SELECT COUNT(*) FROM V$RECV_ROLLBACK_TRX WHERE TRX_ID=" + lostXid + " AND BEGIN_LSN=" + lostStart;
                try (var inspected = environment.databaseConnection()) {
                    assertThat(scalar(inspected, exactEvidence)).as("DM startup rollback identifies B by XID and true START").isEqualTo(1);
                }
                if (missFirstRecovery) {
                    environment.crashDatabase();
                }
                try (var c = environment.databaseConnection(); var control = environment.databaseConnection()) {
                    final long currentStartup = scalar(control, "SELECT STARTUP_COUNT FROM V$DATABASE");
                    assertThat(currentStartup).isEqualTo(firstStartup + (missFirstRecovery ? 2 : 1));
                    assertThat(scalar(control, exactEvidence)).isEqualTo(missFirstRecovery ? 0 : 1);
                    assertThat(scalar(control, "SELECT COUNT(*) FROM " + qualifiedTable() + " WHERE ID=20")).isZero();
                    // C begins before sampling U. It must survive while A's offline commit is dispatched.
                    insert(c, 30, "active across task restart");
                    insert(control, 3, "after crash");
                    control.commit();
                    resumeTask(environment);
                    awaitChanges(consumer, false, change("c", 10, null, "offline commit"), change("c", 3, null, "after crash"));
                    // This commit is strictly after the startup sample U. Keep C open while the worker catches up.
                    insert(control, 5, "past sampled upper");
                    control.commit();
                    awaitChanges(consumer, false, change("c", 5, null, "past sampled upper"));
                    awaitFreshHeartbeat(environment);
                    stopTask(environment);
                    final var protectedOffset = latestStoppedOffset(environment, latestCommitLsn);
                    assertThat(protectedOffset.path("lsn").asLong()).as("last offset after heartbeats and task shutdown must still include B's START")
                            .isLessThanOrEqualTo(lostStart);
                    assertThat(protectedOffset.path("startup_count").asLong()).isEqualTo(currentStartup);

                    resumeTask(environment);
                    // RUNNING can precede the new task's sample. A delivered commit proves it actually started mining.
                    insert(control, 6, "new task is streaming");
                    control.commit();
                    awaitChanges(consumer, false, change("c", 6, null, "new task is streaming"));
                    final long afterSecondSample = scalar(control, "SELECT CUR_LSN FROM V$RLOG");
                    c.commit();
                    insert(control, 4, "after second task");
                    control.commit();
                    awaitChanges(consumer, false, change("c", 30, null, "active across task restart"), change("c", 4, null, "after second task"));
                    awaitFreshHeartbeat(environment);
                    stopTask(environment);
                    final long finalLsn = latestStoppedOffset(environment, latestCommitLsn).path("lsn").asLong();
                    if (missFirstRecovery) {
                        assertThat(finalLsn).as("the second startup erased evidence for B; its START must remain replayable").isLessThanOrEqualTo(lostStart);
                    }
                    else {
                        assertThat(finalLsn).as("the matched B releases after reading strictly beyond the new task's U").isGreaterThan(afterSecondSample);
                    }
                    assertOnlyKnownReplays(consumer);
                }
            }
        }
    }

    @Test
    void shouldReconnectRunningTaskAfterDirtyDatabaseRestart() throws Exception {
        try (var environment = new DamengKafkaConnectEnvironment()) {
            environment.start();
            try (var consumer = consumer(environment, topic)) {
                final long startup;
                final long xid;
                final long start;
                try (var lost = environment.databaseConnection(); var control = environment.databaseConnection()) {
                    execute(control, "CREATE TABLE " + qualifiedTable() + " (ID INT PRIMARY KEY, LABEL VARCHAR(100))");
                    insert(control, 1, "snapshot");
                    control.commit();
                    registerConnector(environment, Map.of("log.mining.transaction.strategy", "incremental",
                            "errors.max.retries", "50", "retriable.restart.connector.wait.ms", "250",
                            "database.socket.timeout.ms", "3000", "log.mining.window.strategy", "fixed", "log.mining.batch.size", "64"));
                    awaitRunning(environment);
                    awaitChanges(consumer, true, change("r", 1, null, "snapshot"));
                    startup = scalar(control, "SELECT STARTUP_COUNT FROM V$DATABASE");
                    final long before = scalar(control, "SELECT CUR_LSN FROM V$RLOG");
                    insert(lost, 20, "lost during active streaming");
                    xid = scalar(lost, "SELECT TRX_ID FROM V$SESSIONS WHERE SESS_ID=SESSID()");
                    insert(control, 2, "durable before crash");
                    control.commit();
                    awaitChanges(consumer, false, change("c", 2, null, "durable before crash"));
                    final var durable = awaitKafkaOffset(environment, latestCommitLsn);
                    start = trueStarts(environment, before, latestCommitLsn).get(xid);
                    assertThat(durable.path("lsn").asLong()).isLessThanOrEqualTo(start);
                    // The task and worker remain RUNNING when the origin is killed.
                    environment.crashDatabase();
                }
                try (var control = environment.databaseConnection()) {
                    assertThat(scalar(control, "SELECT STARTUP_COUNT FROM V$DATABASE")).isEqualTo(startup + 1);
                    assertThat(scalar(control, "SELECT COUNT(*) FROM V$RECV_ROLLBACK_TRX WHERE TRX_ID=" + xid + " AND BEGIN_LSN=" + start)).isEqualTo(1);
                    assertThat(scalar(control, "SELECT COUNT(*) FROM " + qualifiedTable() + " WHERE ID=20")).isZero();
                    insert(control, 3, "after live reconnect");
                    control.commit();
                    awaitChanges(consumer, false, change("c", 3, null, "after live reconnect"));
                    final long afterSample = scalar(control, "SELECT CUR_LSN FROM V$RLOG");
                    insert(control, 4, "past live reconnect");
                    control.commit();
                    awaitChanges(consumer, false, change("c", 4, null, "past live reconnect"));
                    awaitFreshHeartbeat(environment);
                    stopTask(environment);
                    final var latest = latestStoppedOffset(environment, latestCommitLsn);
                    assertThat(latest.path("startup_count").asLong()).isEqualTo(startup + 1);
                    assertThat(latest.path("lsn").asLong()).isGreaterThan(afterSample);
                    assertOnlyKnownReplays(consumer);
                }
            }
        }
    }

    @Test
    void shouldDeliverOnlySurvivingOperationsAcrossIncrementalWindows() throws Exception {
        try (var environment = new DamengKafkaConnectEnvironment()) {
            environment.start();
            try (var a = environment.databaseConnection();
                    var b = environment.databaseConnection();
                    var control = environment.databaseConnection();
                    var consumer = consumer(environment, topic)) {
                execute(control, "CREATE TABLE " + qualifiedTable() + " (ID INT PRIMARY KEY, LABEL VARCHAR(100))");
                insert(control, 1, "snapshot");
                control.commit();
                registerConnector(environment, Map.of("log.mining.transaction.strategy", "incremental", "log.mining.window.strategy", "fixed",
                        "log.mining.batch.size", "64", "log.mining.buffer.type", "hybrid", "log.mining.buffer.memory.bytes", "16384"));
                awaitRunning(environment);
                awaitChanges(consumer, true, change("r", 1, null, "snapshot"));

                insert(a, 10, "initial");
                execute(a, "UPDATE " + qualifiedTable() + " SET LABEL='keep update' WHERE ID=10");
                final var point = a.setSavepoint("BEFORE_DISCARDS");
                for (int id = 100; id < 200; id++) {
                    insert(a, id, "discard on rollback");
                }
                execute(a, "UPDATE " + qualifiedTable() + " SET LABEL='discard same key' WHERE ID=10");
                insert(b, 20, "full rollback");
                insert(control, 2, "before rollback");
                control.commit();
                // Seeing this short transaction at Kafka proves the earlier operations were already mined.
                awaitChanges(consumer, false, change("c", 2, null, "before rollback"));
                a.rollback(point);
                b.rollback();
                insert(control, 3, "after rollbacks");
                control.commit();
                awaitChanges(consumer, false, change("c", 3, null, "after rollbacks"));
                execute(a, "UPDATE " + qualifiedTable() + " SET LABEL='final' WHERE ID=10");
                a.commit();

                final var expected = List.of(change("c", 10, null, "initial"), change("u", 10, "initial", "keep update"), change("u", 10, "keep update", "final"));
                expected.forEach(change -> knownEvents.put(change.signature(), change));
                final List<String> actual = new ArrayList<>();
                final long deadline = System.nanoTime() + TIMEOUT.toNanos();
                while (actual.size() < expected.size() && System.nanoTime() < deadline) {
                    for (var record : consumer.poll(Duration.ofMillis(200))) {
                        actual.add(assertChange(record, false));
                    }
                }
                assertThat(actual).containsExactlyElementsOf(expected.stream().map(ExpectedChange::signature).toList());
                assertThat(scalar(control, "SELECT COUNT(*) FROM " + qualifiedTable())).isEqualTo(4);
                assertThat(scalar(control, "SELECT COUNT(*) FROM " + qualifiedTable() + " WHERE ID=10 AND LABEL='final'")).isEqualTo(1);
                awaitKafkaOffset(environment, latestCommitLsn);
                assertOnlyKnownReplays(consumer);
            }
        }
    }

    private void insert(Connection writer, int id, String label) throws Exception {
        try (var insert = writer.prepareStatement("INSERT INTO " + qualifiedTable() + " VALUES(?,?)")) {
            insert.setInt(1, id);
            insert.setString(2, label);
            assertThat(insert.executeUpdate()).isEqualTo(1);
        }
    }

    private Map<Long, Long> trueStarts(DamengKafkaConnectEnvironment environment, long start, long end) throws Exception {
        try (var miner = environment.miningConnection()) {
            miner.startLogMining(start, end, false);
            try {
                return miner.queryAndMap("SELECT XID, SCN FROM V$LOGMNR_CONTENTS WHERE OPERATION_CODE=6 AND SCN BETWEEN " + start + " AND " + end, rows -> {
                    final Map<Long, Long> result = new HashMap<>();
                    while (rows.next()) {
                        result.put(new BigInteger(1, rows.getBytes(1)).longValueExact(), rows.getLong(2));
                    }
                    return result;
                });
            }
            finally {
                miner.endLogMining();
            }
        }
    }

    private static long scalar(Connection connection, String query) throws Exception {
        try (var statement = connection.createStatement(); var rows = statement.executeQuery(query)) {
            assertThat(rows.next()).as(query).isTrue();
            return rows.getLong(1);
        }
    }

    @Test
    void shouldPreserveTypedCrudThroughBrokerOutageAndWorkerReassignment() throws Exception {
        try (var environment = new DamengKafkaConnectEnvironment(3)) {
            environment.start();
            try (var database = environment.databaseConnection(); var consumer = consumer(environment, topic)) {
                execute(database, "CREATE TABLE " + qualifiedTable() + " (ID INT PRIMARY KEY, LABEL VARCHAR(100), "
                        + "AMOUNT DECIMAL(30,6), COUNTER BIGINT, STAMP TIMESTAMP(6), RAW_VALUE VARBINARY(8), FIXED CHAR(8), FLAG BIT)");
                execute(database, "INSERT INTO " + qualifiedTable() + " VALUES(1,'snapshot',12345678901234567890.123456,"
                        + "9223372036854775807,TIMESTAMP'1965-02-03 12:34:56.123456',0x000180FF,'abc',1)");
                database.commit();
                final var initial = storedTypedRow(database, 1);
                registerConnector(environment, Map.of("decimal.handling.mode", "string", "binary.handling.mode", "base64"));
                awaitRunning(environment);
                final Map<String, TypedChange> known = new HashMap<>();
                awaitTypedChanges(consumer, known, List.of(new TypedChange("r", 1, null, initial)));
                final int oldLeader = environment.pauseTopicLeader(topic);
                final var changed = JSON.createObjectNode();
                try {
                    execute(database, "UPDATE " + qualifiedTable() + " SET LABEL='offline',AMOUNT=-12345678901234567890.654321,"
                            + "COUNTER=-9223372036854775808,STAMP=TIMESTAMP'2024-02-29 23:59:59.999999',RAW_VALUE=0xFF800100,FIXED='xy',FLAG=0 WHERE ID=1");
                    database.commit();
                    changed.setAll((com.fasterxml.jackson.databind.node.ObjectNode) storedTypedRow(database, 1));
                    // Replicated Kafka must elect a replacement and publish the
                    // complete source change while the former leader is paused.
                    awaitTypedChanges(consumer, known, List.of(new TypedChange("u", 1, initial, changed)));
                    Awaitility.await("Kafka elects a replacement topic leader")
                            .atMost(TIMEOUT)
                            .ignoreExceptions()
                            .untilAsserted(() -> assertThat(environment.topicLeader(topic)).isNotEqualTo(oldLeader));
                }
                finally {
                    environment.resumeBroker();
                }
                awaitKafkaOffset(environment, latestCommitLsn);

                environment.addWorker();
                awaitRunning(environment);
                final var status = JSON.readTree(request(environment, "GET", "/connectors/" + connectorName + "/status", null).body());
                environment.killAssignedWorker(status.path("tasks").get(0).path("worker_id").asText());
                // The surviving worker must recover the existing config, offset
                // and history, without registration or a new initial snapshot.
                execute(database, "UPDATE " + qualifiedTable() + " SET ID=2,LABEL='moved' WHERE ID=1");
                database.commit();
                final var moved = storedTypedRow(database, 2);
                execute(database, "INSERT INTO " + qualifiedTable() + " VALUES(3,'nullable',NULL,NULL,NULL,NULL,NULL,NULL)");
                database.commit();
                final var nullable = storedTypedRow(database, 3);
                execute(database, "DELETE FROM " + qualifiedTable() + " WHERE ID=2");
                database.commit();
                awaitRunning(environment);
                awaitTypedChanges(consumer, known, List.of(
                        new TypedChange("d", 1, changed, null), new TypedChange("c", 2, null, moved),
                        new TypedChange("c", 3, null, nullable), new TypedChange("d", 2, moved, null)));
                awaitKafkaOffset(environment, latestCommitLsn);
                assertThat(storedTypedRow(database, 3)).isEqualTo(nullable);
                try (var statement = database.createStatement(); var result = statement.executeQuery("SELECT COUNT(*) FROM " + qualifiedTable())) {
                    assertThat(result.next()).isTrue();
                    assertThat(result.getInt(1)).isEqualTo(1);
                }
            }
        }
    }

    private JsonNode storedTypedRow(Connection database, int id) throws Exception {
        final var row = JSON.createObjectNode();
        try (var statement = database.createStatement(); var result = statement.executeQuery("SELECT * FROM " + qualifiedTable() + " WHERE ID=" + id)) {
            assertThat(result.next()).isTrue();
            row.put("ID", result.getInt("ID"));
            row.put("LABEL", result.getString("LABEL"));
            row.put("AMOUNT", result.getBigDecimal("AMOUNT") == null ? null : result.getBigDecimal("AMOUNT").toPlainString());
            if (result.getObject("COUNTER") == null) {
                row.putNull("COUNTER");
            }
            else {
                row.put("COUNTER", result.getLong("COUNTER"));
            }
            if (result.getObject("STAMP") == null) {
                row.putNull("STAMP");
            }
            else {
                final var time = result.getTimestamp("STAMP").toLocalDateTime();
                row.put("STAMP", time.toEpochSecond(ZoneOffset.UTC) * 1_000_000 + time.getNano() / 1_000);
            }
            row.put("RAW_VALUE", result.getBytes("RAW_VALUE") == null ? null : Base64.getEncoder().encodeToString(result.getBytes("RAW_VALUE")));
            row.put("FIXED", result.getString("FIXED"));
            if (result.getObject("FLAG") == null) {
                row.putNull("FLAG");
            }
            else {
                row.put("FLAG", result.getBoolean("FLAG"));
            }
            assertThat(result.next()).isFalse();
        }
        return row;
    }

    private void awaitTypedChanges(KafkaConsumer<String, String> consumer, Map<String, TypedChange> known, List<TypedChange> expected) throws Exception {
        final Set<String> remaining = new HashSet<>();
        expected.forEach(change -> {
            known.put(change.signature(), change);
            remaining.add(change.signature());
        });
        final List<String> observed = new ArrayList<>();
        final boolean allowSnapshot = expected.stream().anyMatch(change -> change.operation().equals("r"));
        final long deadline = System.nanoTime() + TIMEOUT.toNanos();
        while (!remaining.isEmpty() && System.nanoTime() < deadline) {
            for (var record : consumer.poll(Duration.ofMillis(200))) {
                final var value = JSON.readTree(record.value());
                if (!allowSnapshot) {
                    assertThat(value.path("op").asText()).as("durable Kafka offsets prevent another initial snapshot").isNotEqualTo("r");
                }
                final var signature = value.path("op").asText() + ":" + JSON.readTree(record.key()).path("ID").asInt();
                final var change = known.get(signature);
                assertThat(change).as("unexpected typed event %s", value).isNotNull();
                assertThat(value.path("before")).isEqualTo(change.before() == null ? JSON.getNodeFactory().nullNode() : change.before());
                assertThat(value.path("after")).isEqualTo(change.after() == null ? JSON.getNodeFactory().nullNode() : change.after());
                assertThat(value.path("source").path("connector").asText()).isEqualTo("dameng");
                latestCommitLsn = Math.max(latestCommitLsn, value.path("source").path("commit_lsn").asLong());
                if (remaining.remove(signature)) {
                    observed.add(signature);
                }
            }
        }
        assertThat(remaining).isEmpty();
        assertThat(observed).as("first delivery retains the source operation order")
                .containsExactlyElementsOf(expected.stream().map(TypedChange::signature).toList());
    }

    private record TypedChange(String operation, int id, JsonNode before, JsonNode after) {
        String signature() {
            return operation + ":" + id;
        }
    }

    private void assertPluginIsLoaded(DamengKafkaConnectEnvironment environment) throws Exception {
        final var worker = request(environment, "GET", "/", null);
        assertThat(worker.statusCode()).isEqualTo(200);
        assertThat(JSON.readTree(worker.body()).path("version").asText())
                .as("the packaged regression runs the selected Kafka Connect worker version")
                .isEqualTo(System.getProperty("dameng.connect.kafka.version"));
        final var response = request(environment, "GET", "/connector-plugins", null);
        assertThat(response.statusCode()).isEqualTo(200);
        final var plugins = JSON.readTree(response.body());
        assertThat(plugins.isArray()).isTrue();
        boolean found = false;
        for (JsonNode plugin : plugins) {
            if (CONNECTOR_CLASS.equals(plugin.path("class").asText())) {
                assertThat(plugin.path("type").asText()).isEqualTo("source");
                assertThat(plugin.path("version").asText()).isEqualTo(Module.version());
                found = true;
            }
        }
        assertThat(found).as("packaged Dameng connector is discovered through plugin.path").isTrue();
    }

    private void registerConnector(DamengKafkaConnectEnvironment environment) throws Exception {
        registerConnector(environment, Map.of());
    }

    private void registerConnector(DamengKafkaConnectEnvironment environment, Map<String, String> overrides) throws Exception {
        final Map<String, String> config = new HashMap<>();
        config.put("connector.class", CONNECTOR_CLASS);
        config.put("tasks.max", "1");
        config.put("topic.prefix", prefix);
        config.put("database.hosts", "dameng:5236");
        config.put("database.user", DamengKafkaConnectEnvironment.DATABASE_USER);
        config.put("database.password", DamengKafkaConnectEnvironment.DATABASE_PASSWORD);
        config.put("database.dbname", "DAMENG");
        config.put("table.include.list", "SYSDBA\\." + table);
        config.put("snapshot.mode", "initial");
        config.put("snapshot.locking.mode", "shared");
        config.put("schema.history.internal.kafka.bootstrap.servers", environment.internalBootstrapServers());
        config.put("schema.history.internal.kafka.topic", historyTopic);
        config.put("include.schema.changes", "false");
        config.put("tombstones.on.delete", "false");
        config.put("heartbeat.interval.ms", "1000");
        config.put("poll.interval.ms", "100");
        config.putAll(overrides);
        final var response = request(environment, "POST", "/connectors", JSON.writeValueAsString(Map.of("name", connectorName, "config", config)));
        assertThat(response.statusCode()).as(response.body()).isEqualTo(201);
    }

    private void stopTask(DamengKafkaConnectEnvironment environment) throws Exception {
        final var stopped = request(environment, "PUT", "/connectors/" + connectorName + "/stop", "");
        assertThat(stopped.statusCode()).isIn(202, 204);
        Awaitility.await("connector and task stop").atMost(TIMEOUT).untilAsserted(() -> {
            final var response = request(environment, "GET", "/connectors/" + connectorName + "/status", null);
            assertThat(response.statusCode()).as(response.body()).isEqualTo(200);
            final var status = JSON.readTree(response.body());
            assertThat(status.path("connector").path("state").asText()).isEqualTo("STOPPED");
            assertThat(status.path("tasks").size()).isZero();
        });
    }

    private void resumeTask(DamengKafkaConnectEnvironment environment) throws Exception {
        final var resumed = request(environment, "PUT", "/connectors/" + connectorName + "/resume", "");
        assertThat(resumed.statusCode()).isIn(202, 204);
        awaitRunning(environment);
    }

    private void awaitRunning(DamengKafkaConnectEnvironment environment) {
        Awaitility.await("connector and task are RUNNING").atMost(TIMEOUT).pollInterval(Duration.ofMillis(250)).untilAsserted(() -> {
            final var response = request(environment, "GET", "/connectors/" + connectorName + "/status", null);
            assertThat(response.statusCode()).as(response.body()).isEqualTo(200);
            final var status = JSON.readTree(response.body());
            assertThat(status.path("connector").path("state").asText()).as(response.body()).isEqualTo("RUNNING");
            assertThat(status.path("tasks").size()).as(response.body()).isEqualTo(1);
            assertThat(status.path("tasks").get(0).path("state").asText()).as(response.body()).isEqualTo("RUNNING");
        });
    }

    private void awaitKafkaHistory(DamengKafkaConnectEnvironment environment) throws Exception {
        try (var consumer = consumer(environment, historyTopic)) {
            final long deadline = System.nanoTime() + TIMEOUT.toNanos();
            while (System.nanoTime() < deadline) {
                for (var record : consumer.poll(Duration.ofMillis(200))) {
                    if (record.value() != null && record.value().contains(table) && record.value().contains("dameng.object.id")) {
                        assertThat(JSON.readTree(record.value()).path("tableChanges").isArray()).isTrue();
                        return;
                    }
                }
            }
            throw new AssertionError("Kafka schema history did not persist the captured table and physical object identity");
        }
    }

    private void awaitFreshHeartbeat(DamengKafkaConnectEnvironment environment) {
        final var partition = new TopicPartition("__debezium-heartbeat." + prefix, 0);
        try (var consumer = consumer(environment, partition.topic())) {
            consumer.unsubscribe();
            consumer.assign(List.of(partition));
            consumer.seek(partition, consumer.endOffsets(List.of(partition)).get(partition));
            Awaitility.await("heartbeat emitted after the downstream witness").atMost(TIMEOUT)
                    .until(() -> !consumer.poll(Duration.ofMillis(200)).isEmpty());
        }
    }

    private JsonNode latestStoppedOffset(DamengKafkaConnectEnvironment environment, long commitLsn) throws Exception {
        final var topic = DamengKafkaConnectEnvironment.OFFSET_TOPIC;
        final var partition = new TopicPartition(topic, 0);
        try (var consumer = consumer(environment, topic)) {
            consumer.unsubscribe();
            consumer.assign(List.of(partition));
            consumer.seekToBeginning(List.of(partition));
            final long end = consumer.endOffsets(List.of(partition)).get(partition);
            final long deadline = System.nanoTime() + TIMEOUT.toNanos();
            JsonNode latest = null;
            while (consumer.position(partition) < end && System.nanoTime() < deadline) {
                for (var record : consumer.poll(Duration.ofMillis(200))) {
                    final var key = JSON.readTree(record.key());
                    if (record.offset() < end && connectorName.equals(key.path(0).asText()) && prefix.equals(key.path(1).path("server").asText())) {
                        latest = record.value() == null ? null : JSON.readTree(record.value());
                    }
                }
            }
            assertThat(consumer.position(partition)).as("drained the full stopped offset topic").isGreaterThanOrEqualTo(end);
            assertThat(latest).isNotNull();
            assertThat(latest.path("commit_lsn").asLong()).isGreaterThanOrEqualTo(commitLsn);
            return latest;
        }
    }

    private JsonNode awaitKafkaOffset(DamengKafkaConnectEnvironment environment, long commitLsn) throws Exception {
        assertThat(commitLsn).isPositive();
        try (var consumer = consumer(environment, DamengKafkaConnectEnvironment.OFFSET_TOPIC)) {
            final long deadline = System.nanoTime() + TIMEOUT.toNanos();
            while (System.nanoTime() < deadline) {
                for (var record : consumer.poll(Duration.ofMillis(200))) {
                    if (record.key() != null && record.key().contains(connectorName) && record.value() != null) {
                        final var offset = JSON.readTree(record.value());
                        if (offset.path("commit_lsn").asLong() >= commitLsn) {
                            assertThat(offset.path("lsn").asLong()).isPositive();
                            assertThat(offset.path("database_magic").asLong()).isNotZero();
                            return offset;
                        }
                    }
                }
            }
            throw new AssertionError("Kafka offset topic did not durably record commit LSN " + commitLsn);
        }
    }

    private void awaitChanges(KafkaConsumer<String, String> consumer, boolean allowSnapshot, ExpectedChange... expected) throws Exception {
        final Set<String> remaining = new HashSet<>();
        for (var change : expected) {
            knownEvents.put(change.signature(), change);
            remaining.add(change.signature());
        }
        final long deadline = System.nanoTime() + TIMEOUT.toNanos();
        while (!remaining.isEmpty() && System.nanoTime() < deadline) {
            for (var record : consumer.poll(Duration.ofMillis(200))) {
                remaining.remove(assertChange(record, allowSnapshot));
            }
        }
        assertThat(remaining).as("every expected committed change reaches Kafka; at-least-once duplicates are allowed").isEmpty();
    }

    private String assertChange(ConsumerRecord<String, String> record, boolean allowSnapshot) throws Exception {
        assertThat(record.topic()).isEqualTo(topic);
        assertThat(record.value()).isNotNull();
        final var value = JSON.readTree(record.value());
        final var key = JSON.readTree(record.key());
        final String operation = value.path("op").asText();
        if (!allowSnapshot) {
            assertThat(operation).as("stored Kafka offset prevents another initial snapshot").isNotEqualTo("r");
        }
        final int id = key.path("ID").asInt();
        final String signature = operation + ":" + id + ":" + text(value.path("after"), "LABEL");
        final var expected = knownEvents.get(signature);
        assertThat(expected).as("unexpected event: %s", value).isNotNull();
        assertRow(value.get("before"), expected.id(), expected.beforeLabel(), expected.beforeExtra());
        assertRow(value.get("after"), expected.id(), expected.afterLabel(), expected.afterExtra());
        assertThat(value.path("source").path("connector").asText()).isEqualTo("dameng");
        assertThat(value.path("source").path("schema").asText()).isEqualTo("SYSDBA");
        assertThat(value.path("source").path("table").asText()).isEqualTo(table);
        final var source = value.path("source");
        latestCommitLsn = Math.max(latestCommitLsn, source.path("commit_lsn").asLong());
        if (!operation.equals("r")) {
            final var position = new EventPosition(source.get("transaction_id").textValue(), source.get("commit_lsn").longValue(),
                    source.get("change_lsn").longValue(), source.get("event_serial_no").longValue());
            final var previous = deliveredPositions.putIfAbsent(signature, position);
            if (previous != null) {
                assertThat(position).as("a replay of the same change retains its identity").isEqualTo(previous);
                repeatedDeliveries++;
            }
            assertThat(deliveredChanges.computeIfAbsent(position, ignored -> signature)).as("each position identifies a single change").isEqualTo(signature);
        }
        return signature;
    }

    private void assertOnlyKnownReplays(KafkaConsumer<String, String> consumer) throws Exception {
        final long deadline = System.nanoTime() + Duration.ofSeconds(2).toNanos();
        while (System.nanoTime() < deadline) {
            for (var record : consumer.poll(Duration.ofMillis(100))) {
                assertChange(record, false);
            }
        }
    }

    private static void assertRow(JsonNode row, int id, String label, String extra) {
        if (label == null) {
            assertThat(row == null || row.isNull()).isTrue();
        }
        else {
            assertThat(row).isNotNull();
            assertThat(row.path("ID").asInt()).isEqualTo(id);
            assertThat(text(row, "LABEL")).isEqualTo(label);
            assertThat(text(row, "EXTRA")).isEqualTo(extra);
        }
    }

    private static String text(JsonNode node, String field) {
        return node.path(field).isMissingNode() || node.path(field).isNull() ? null : node.path(field).asText();
    }

    private static KafkaConsumer<String, String> consumer(DamengKafkaConnectEnvironment environment, String topic) {
        final var consumer = new KafkaConsumer<String, String>(Map.of(
                ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, environment.bootstrapServers(),
                ConsumerConfig.GROUP_ID_CONFIG, "dameng-connect-reader-" + UUID.randomUUID(),
                ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest",
                ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false"), new StringDeserializer(), new StringDeserializer());
        consumer.subscribe(List.of(topic));
        return consumer;
    }

    private static HttpResponse<String> request(DamengKafkaConnectEnvironment environment, String method, String path, String body) throws Exception {
        final var request = HttpRequest.newBuilder(URI.create(environment.workerUrl() + path)).timeout(Duration.ofSeconds(30))
                .header("Content-Type", "application/json")
                .method(method, body == null ? HttpRequest.BodyPublishers.noBody() : HttpRequest.BodyPublishers.ofString(body)).build();
        return HTTP.send(request, HttpResponse.BodyHandlers.ofString());
    }

    private static ExpectedChange change(String operation, int id, String before, String after) {
        return new ExpectedChange(operation, id, before, after, null, null);
    }

    private String qualifiedTable() {
        return "\"SYSDBA\".\"" + table + "\"";
    }

    private static void execute(Connection connection, String sql) throws Exception {
        try (var statement = connection.createStatement()) {
            statement.execute(sql);
        }
    }

    private record EventPosition(String xid, long commitLsn, long changeLsn, long serial) {
    }

    private record ExpectedChange(String operation, int id, String beforeLabel, String afterLabel, String beforeExtra, String afterExtra) {
        private String signature() {
            return operation + ":" + id + ":" + afterLabel;
        }
    }
}
