/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.dameng;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.nio.file.Path;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.List;
import java.util.UUID;

import org.awaitility.Awaitility;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;

import io.debezium.config.Configuration;
import io.debezium.connector.dameng.DamengConnectorConfig.LogMiningBufferType;
import io.debezium.connector.dameng.logminer.LogMinerRow;
import io.debezium.connector.dameng.logminer.LogMinerTransactionBuffer;

/** Verifies transaction boundaries and rollback visibility across real LogMiner sessions. */
class DamengLogMiningWindowIT {
    @TempDir
    Path directory;

    @BeforeAll
    static void startDatabase() throws Exception {
        DamengTestDatabase.start();
    }

    @AfterAll
    static void stopDatabase() {
        DamengTestDatabase.stop();
    }

    @ParameterizedTest
    @ValueSource(strings = { "commit", "rollback", "statement-failure", "savepoint-only", "bulk-update", "bulk-delete" })
    void shouldInspectRollbackMarkersWithoutAssumingExplicitSavepoints(String outcome) throws Exception {
        final var table = DamengTestDatabase.schema() + ".DBZ_BOUNDARY_" + UUID.randomUUID().toString().replace("-", "").substring(0, 12);
        try (var miner = new DamengConnection(Configuration.create().with("hosts", DamengTestDatabase.hosts()).with("user", DamengTestDatabase.user())
                .with("password", DamengTestDatabase.password()).build());
                var writer = DriverManager.getConnection(DamengTestDatabase.jdbcUrl(), DamengTestDatabase.user(), DamengTestDatabase.password())) {
            miner.execute("CREATE TABLE " + table + " (ID INT PRIMARY KEY, NAME VARCHAR(30), CHECK(ID>0))");
            try {
                writer.setAutoCommit(false);
                final long start = miner.currentLsn();
                try (var statement = writer.createStatement()) {
                    statement.execute("INSERT INTO " + table + " VALUES(1,'keep')");
                    final long boundary = miner.currentLsn();
                    final var before = mine(miner, start, boundary);
                    if (outcome.equals("statement-failure")) {
                        assertThatThrownBy(() -> statement.execute("INSERT INTO " + table + " SELECT 2,'failed' FROM DUAL UNION ALL SELECT -1,'failed' FROM DUAL"))
                                .isInstanceOf(SQLException.class);
                        statement.execute("INSERT INTO " + table + " VALUES(3,'after failure')");
                    }
                    else if (outcome.equals("savepoint-only")) {
                        writer.setSavepoint("UNUSED_POINT");
                    }
                    else if (outcome.equals("bulk-update")) {
                        statement.execute("UPDATE " + table + " SET NAME='updated'");
                    }
                    else if (outcome.equals("bulk-delete")) {
                        statement.execute("DELETE FROM " + table);
                    }
                    if (outcome.equals("rollback")) {
                        writer.rollback();
                    }
                    else {
                        writer.commit();
                    }
                    final long end = miner.currentLsn();
                    final var forward = mine(miner, boundary + 1, end);
                    final var complete = mine(miner, start, end);
                    System.out.println("BOUNDARY_PROBE " + outcome + " before=" + before + " forward=" + forward + " complete=" + complete);
                    miner.startLogMining(start, end, false);
                    try {
                        miner.query("SELECT * FROM V$LOGMNR_CONTENTS WHERE OPERATION_CODE=36 ORDER BY SCN, SSN", rows -> {
                            while (rows.next()) {
                                final var detail = new StringBuilder("MARKER_DETAIL " + outcome);
                                for (int i = 1; i <= rows.getMetaData().getColumnCount(); i++) {
                                    detail.append(' ').append(rows.getMetaData().getColumnLabel(i)).append('=');
                                    final var value = rows.getObject(i);
                                    detail.append(value instanceof byte[] bytes ? HexFormat.of().formatHex(bytes) : value);
                                }
                                System.out.println(detail);
                            }
                        });
                    }
                    finally {
                        miner.endLogMining();
                    }
                    assertThat(complete).isNotEmpty();
                }
            }
            finally {
                writer.rollback();
                miner.execute("DROP TABLE " + table);
            }
        }
    }

    @ParameterizedTest
    @ValueSource(strings = { "commit", "savepoint", "rollback" })
    void shouldExposeTransactionOutcomeWhenMiningStartsInsideATransaction(String outcome) throws Exception {
        final var table = DamengTestDatabase.schema() + ".DBZ_WINDOW_" + UUID.randomUUID().toString().replace("-", "").substring(0, 12);
        try (var miner = new DamengConnection(Configuration.create().with("hosts", DamengTestDatabase.hosts()).with("user", DamengTestDatabase.user())
                .with("password", DamengTestDatabase.password()).build());
                var writer = DriverManager.getConnection(DamengTestDatabase.jdbcUrl(), DamengTestDatabase.user(), DamengTestDatabase.password())) {
            miner.execute("CREATE TABLE " + table + " (ID INT PRIMARY KEY, NAME VARCHAR(30))");
            try {
                writer.setAutoCommit(false);
                final long start = miner.currentLsn();
                try (var statement = writer.createStatement()) {
                    statement.execute("INSERT INTO " + table + " VALUES(1,'keep')");
                    final var savepoint = writer.setSavepoint("WINDOW_POINT");
                    statement.execute("INSERT INTO " + table + " VALUES(2,'discard')");
                    final long boundary = miner.currentLsn();
                    final var before = mine(miner, start, boundary);
                    final var inserted = before.stream().filter(row -> row.sql() != null && row.sql().contains("'discard'")).findFirst().orElseThrow();
                    assertThat(inserted.rollback()).isZero();
                    if (outcome.equals("rollback")) {
                        writer.rollback();
                    }
                    else {
                        if (outcome.equals("savepoint")) {
                            writer.rollback(savepoint);
                        }
                        writer.commit();
                    }
                    final long end = miner.currentLsn();
                    final var forward = mine(miner, boundary + 1, end).stream().filter(row -> row.xid().equals(inserted.xid())).toList();
                    final var complete = mine(miner, start, end).stream().filter(row -> row.xid().equals(inserted.xid())).toList();
                    System.out.println("WINDOW_PROBE " + outcome + " start=" + start + " boundary=" + boundary + " end=" + end
                            + " before=" + before + " forward=" + forward + " complete=" + complete);
                    assertThat(forward).anySatisfy(row -> assertThat(row.operation()).isEqualTo(outcome.equals("rollback") ? 36 : 7));
                    final var finalInsert = complete.stream().filter(row -> inserted.lsn() == row.lsn() && row.operation() == 1).findFirst().orElseThrow();
                    assertThat(finalInsert.rollback()).isEqualTo(outcome.equals("commit") ? 0 : 1);
                }
            }
            finally {
                writer.rollback();
                miner.execute("DROP TABLE " + table);
            }
        }
    }

    private List<Row> mine(DamengConnection miner, long start, long end) throws Exception {
        return mine(miner, start, end, null);
    }

    private List<Row> mine(DamengConnection miner, long start, long end, String xidFilter) throws Exception {
        Awaitility.await().atMost(Duration.ofSeconds(30)).pollInterval(Duration.ofMillis(100)).until(() -> miner.latestArchivedLsn() >= end);
        miner.startLogMining(start, end, false);
        try {
            return miner.queryAndMap("SELECT SCN, START_SCN, COMMIT_SCN, XID, OPERATION_CODE, ROLL_BACK, SQL_REDO, RS_ID FROM V$LOGMNR_CONTENTS "
                    + "WHERE SCN >= " + start + " AND SCN <= " + end
                    + (xidFilter == null ? "" : " AND XID=HEXTORAW('" + xidFilter + "')") + " ORDER BY SCN, SSN", rows -> {
                        final List<Row> result = new ArrayList<>();
                        while (rows.next()) {
                            final var xid = rows.getBytes(4);
                            result.add(new Row(rows.getLong(1), rows.getLong(2), rows.getLong(3), xid == null ? "" : HexFormat.of().formatHex(xid),
                                    rows.getInt(5), rows.getInt(6), rows.getString(7), rows.getString(8)));
                        }
                        return result;
                    });
        }
        finally {
            miner.endLogMining();
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = { false, true })
    void shouldDistinguishEmptySavepointRollbackFromFullRollback(boolean full) throws Exception {
        final var table = DamengTestDatabase.schema() + ".DBZ_EMPTY_" + UUID.randomUUID().toString().replace("-", "").substring(0, 12);
        try (var miner = new DamengConnection(Configuration.create().with("hosts", DamengTestDatabase.hosts()).with("user", DamengTestDatabase.user())
                .with("password", DamengTestDatabase.password()).build());
                var writer = DriverManager.getConnection(DamengTestDatabase.jdbcUrl(), DamengTestDatabase.user(), DamengTestDatabase.password())) {
            miner.execute("CREATE TABLE " + table + " (ID INT PRIMARY KEY)");
            try {
                writer.setAutoCommit(false);
                final long start = miner.currentLsn();
                final var point = writer.setSavepoint("BEFORE_FIRST_DML");
                try (var statement = writer.createStatement()) {
                    statement.execute("INSERT INTO " + table + " VALUES(1)");
                    writer.setSavepoint("SECOND_POINT");
                    statement.execute("INSERT INTO " + table + " VALUES(2)");
                    final var before = mine(miner, start, miner.currentLsn());
                    final var xid = before.stream().filter(row -> row.operation() == 1).findFirst().orElseThrow().xid();
                    if (full) {
                        writer.rollback();
                    }
                    else {
                        writer.rollback(point);
                    }
                    final long end = miner.currentLsn();
                    final var rolled = mine(miner, start, end).stream().filter(row -> row.xid().equals(xid)).toList();
                    System.out.println("EMPTY_ROLLBACK full=" + full + " before=" + before + " after=" + rolled);
                    assertThat(rolled.stream().filter(row -> row.operation() == 1)).hasSize(2)
                            .allSatisfy(row -> assertThat(row.rollback()).isEqualTo(1));
                    assertThat(rolled.stream().filter(row -> row.operation() == 6)).hasSize(1)
                            .allSatisfy(row -> assertThat(row.rollback()).isEqualTo(1));
                    final var markers = rolled.stream().filter(row -> row.operation() == 36).toList();
                    assertThat(markers).isNotEmpty();
                    final var terminal = markers.get(markers.size() - 1);
                    assertThat(terminal.rollback()).isEqualTo(full ? 1 : 0);
                    if (full) {
                        assertThat(terminal.recordSetId()).isEqualTo("-1");
                    }
                    else {
                        assertThat(terminal.recordSetId()).isNotEqualTo("-1");
                    }
                    if (!full) {
                        statement.execute("INSERT INTO " + table + " VALUES(3)");
                        writer.commit();
                        final var completed = mine(miner, start, miner.currentLsn());
                        assertThat(completed).anySatisfy(row -> {
                            assertThat(row.xid()).isEqualTo(xid);
                            assertThat(row.operation()).isEqualTo(7);
                        });
                    }
                }
            }
            finally {
                writer.rollback();
                miner.execute("DROP TABLE " + table);
            }
        }
    }

    @ParameterizedTest
    @EnumSource(LogMiningBufferType.class)
    void shouldReleaseFullRollbackMinedWithoutItsStart(LogMiningBufferType type) throws Exception {
        final var table = DamengTestDatabase.schema() + ".DBZ_SUFFIX_" + UUID.randomUUID().toString().replace("-", "").substring(0, 12);
        try (var miner = new DamengConnection(Configuration.create().with("hosts", DamengTestDatabase.hosts()).with("user", DamengTestDatabase.user())
                .with("password", DamengTestDatabase.password()).build());
                var writer = DriverManager.getConnection(DamengTestDatabase.jdbcUrl(), DamengTestDatabase.user(), DamengTestDatabase.password())) {
            miner.execute("CREATE TABLE " + table + " (ID INT PRIMARY KEY, NAME VARCHAR(30))");
            try {
                writer.setAutoCommit(false);
                final long start = miner.currentLsn();
                try (var statement = writer.createStatement()) {
                    statement.execute("INSERT INTO " + table + " VALUES(1,'rollback suffix')");
                }
                final var before = mine(miner, start, miner.currentLsn());
                final var inserted = before.stream().filter(row -> row.operation() == 1 && row.sql() != null && row.sql().contains("'rollback suffix'"))
                        .findFirst().orElseThrow();
                assertThat(inserted.startLsn()).isPositive();
                writer.rollback();
                final long end = miner.currentLsn();
                final var suffix = mine(miner, inserted.startLsn() + 1, end).stream().filter(row -> row.xid().equals(inserted.xid())).toList();
                assertThat(suffix).isNotEmpty().allSatisfy(row -> {
                    assertThat(row.operation()).isNotEqualTo(6);
                    assertThat(row.startLsn()).isZero();
                });
                assertThat(suffix).anySatisfy(row -> {
                    assertThat(row.operation()).isEqualTo(36);
                    assertThat(row.rollback()).isEqualTo(1);
                    assertThat(row.recordSetId()).isEqualTo("-1");
                });
                try (var buffer = new LogMinerTransactionBuffer(4096, 8192, 10, directory, 1048576, 0, type)) {
                    for (var row : suffix) {
                        buffer.add(new LogMinerRow(row.lsn(), row.startLsn(), row.commitLsn(), row.xid(), row.operation(), row.rollback(),
                                null, null, null, row.sql(), row.recordSetId(), 0, 0, Instant.EPOCH));
                    }
                    assertThat(buffer.committedTransactions()).isEmpty();
                    assertThat(buffer.completeWindow(end)).isEqualTo(end);
                    assertThat(buffer.openTransactions()).isZero();
                    assertThat(buffer.bufferedRecords()).isZero();
                    assertThat(buffer.memoryBytes()).isZero();
                    assertThat(buffer.diskBytes()).isZero();
                }
            }
            finally {
                writer.rollback();
                miner.execute("DROP TABLE " + table);
            }
        }
    }

    @ParameterizedTest
    @EnumSource(LogMiningBufferType.class)
    void shouldDiscardFullyRolledBackDdlFromLogMiner(LogMiningBufferType type) throws Exception {
        final var table = DamengTestDatabase.schema() + ".DBZ_DDL_RB_" + UUID.randomUUID().toString().replace("-", "").substring(0, 10);
        try (var miner = new DamengConnection(Configuration.create().with("hosts", DamengTestDatabase.hosts()).with("user", DamengTestDatabase.user())
                .with("password", DamengTestDatabase.password()).build());
                var writer = DriverManager.getConnection(DamengTestDatabase.jdbcUrl(), DamengTestDatabase.user(), DamengTestDatabase.password());
                var statement = writer.createStatement();
                var buffer = new LogMinerTransactionBuffer(type == LogMiningBufferType.MEMORY ? 65536 : 800,
                        8192, 10, directory, 1048576, 0, type, true)) {
            statement.execute("CREATE TABLE " + table + " (ID INT PRIMARY KEY)");
            statement.execute("INSERT INTO " + table + " VALUES(1)");
            statement.execute("INSERT INTO " + table + " VALUES(2)");
            try {
                writer.setAutoCommit(false);
                final long start = miner.currentLsn();
                assertThatThrownBy(() -> statement.execute("ALTER TABLE " + table + " ADD C INT DEFAULT 1 UNIQUE"))
                        .isInstanceOf(SQLException.class);
                writer.rollback();
                final long end = miner.currentLsn();
                final var full = mine(miner, start, end);
                final var ddl = full.stream().filter(row -> row.operation() == 5 && row.sql().contains(table)).findFirst().orElseThrow();
                final var transaction = full.stream().filter(row -> row.xid().equals(ddl.xid())).toList();
                assertThat(transaction).allSatisfy(row -> assertThat(row.rollback()).isEqualTo(1));
                assertThat(transaction.get(0).operation()).isEqualTo(6);
                final var terminal = transaction.get(transaction.size() - 1);
                assertThat(terminal.operation()).isEqualTo(36);
                assertThat(terminal.recordSetId()).isEqualTo("-1");

                feedTransaction(buffer, transaction.subList(0, transaction.size() - 1), ddl.xid());
                assertThat(buffer.committedTransactions()).isEmpty();
                assertThat(buffer.openTransactions()).isOne();
                assertThat(buffer.bufferedRecords()).isZero();
                assertThat(buffer.diskBytes()).isZero();
                assertThat(buffer.completeWindow(terminal.lsn() - 1)).isEqualTo(transaction.get(0).lsn());
                feedTransaction(buffer, List.of(terminal), ddl.xid());
                assertThat(buffer.committedTransactions()).isEmpty();
                assertThat(buffer.openTransactions()).isZero();
                assertThat(buffer.bufferedRecords()).isZero();
                assertThat(buffer.completeWindow(end)).isEqualTo(end);
                assertThat(buffer.memoryBytes()).isZero();
                assertThat(buffer.diskBytes()).isZero();
                try (var result = statement.executeQuery("SELECT * FROM " + table)) {
                    assertThat(result.getMetaData().getColumnCount()).isEqualTo(1);
                    assertThat(result.getMetaData().getColumnName(1)).isEqualTo("ID");
                    assertThat(result.next()).isTrue();
                    assertThat(result.next()).isTrue();
                    assertThat(result.next()).isFalse();
                }
            }
            finally {
                writer.rollback();
                miner.execute("DROP TABLE " + table);
            }
        }
    }

    @Test
    void shouldMatchCompleteMiningForSpilledSavepointRollbackAndTriggerRows() throws Exception {
        final var table = DamengTestDatabase.schema() + ".DBZ_ORACLE_" + UUID.randomUUID().toString().replace("-", "").substring(0, 10);
        final var audit = table + "_AUD";
        final var padding = table + "_PAD";
        try (var miner = new DamengConnection(Configuration.create().with("hosts", DamengTestDatabase.hosts()).with("user", DamengTestDatabase.user())
                .with("password", DamengTestDatabase.password()).build());
                var writer = DriverManager.getConnection(DamengTestDatabase.jdbcUrl(), DamengTestDatabase.user(), DamengTestDatabase.password());
                var buffer = new LogMinerTransactionBuffer(4096, 8192, 16, directory, 1048576, 0, LogMiningBufferType.HYBRID, true)) {
            miner.execute("CREATE TABLE " + table + " (ID INT PRIMARY KEY, VAL VARCHAR(30))", "CREATE TABLE " + audit + " (ID INT, VAL VARCHAR(30))",
                    "CREATE TABLE " + padding + " (ID INT, VAL VARCHAR(2400))");
            try (var statement = writer.createStatement()) {
                miner.execute("CREATE TRIGGER " + table + "_TR AFTER INSERT OR UPDATE ON " + table
                        + " FOR EACH ROW BEGIN INSERT INTO " + audit + " VALUES(:NEW.ID,:NEW.VAL); END;");
                writer.setAutoCommit(false);
                final long start = miner.currentLsn();
                statement.execute("INSERT INTO " + table + " VALUES(1,'original')");
                statement.execute("UPDATE " + table + " SET VAL='kept' WHERE ID=1");
                final var point = writer.setSavepoint("KEEP_FIRST_TWO");
                for (int i = 10; i < 60; i++) {
                    statement.execute("INSERT INTO " + table + " VALUES(" + i + ",'discard')");
                }
                final long first = miner.currentLsn();
                final var prefix = mine(miner, start, first);
                final var xid = prefix.stream().filter(row -> row.operation() == 1 && row.sql().contains("'original'")).findFirst().orElseThrow().xid();
                feedTransaction(buffer, prefix, xid);
                assertThat(buffer.committedTransactions()).isEmpty();
                assertThat(buffer.diskBytes()).as("rollback must reach rows already spilled to disk").isPositive();
                assertThat(buffer.completeWindow(first)).isLessThan(first);

                // Rotate the physical archive before emitting undo. A switch can need more redo on a quiet fixture.
                final int filesBefore = miner.readArchiveLogFiles().size();
                miner.execute("ALTER SYSTEM SWITCH LOGFILE");
                for (int i = 0; i < 32 && miner.readArchiveLogFiles().size() == filesBefore; i++) {
                    miner.execute("INSERT INTO " + padding + " SELECT LEVEL,RPAD('pad',2400,'x') FROM DUAL CONNECT BY LEVEL<=2048");
                }
                assertThat(miner.readArchiveLogFiles()).hasSizeGreaterThan(filesBefore);
                writer.rollback(point);
                final long middle = miner.currentLsn();
                feedTransaction(buffer, mine(miner, first + 1, middle, xid), xid);
                assertThat(buffer.committedTransactions()).isEmpty();
                buffer.completeWindow(middle);

                statement.execute("UPDATE " + table + " SET VAL='final' WHERE ID=1");
                writer.commit();
                final long end = miner.currentLsn();
                feedTransaction(buffer, mine(miner, middle + 1, end), xid);
                final var committed = buffer.committedTransactions();
                assertThat(committed).hasSize(1);
                final List<String> actual = new ArrayList<>();
                try (var rows = committed.get(0).open()) {
                    for (LogMinerRow row; (row = rows.next()) != null;) {
                        actual.add(row.redo());
                    }
                }
                assertThat(miner.archiveLogsForRange(start, end)).as("the same transaction spans physical archive files").hasSizeGreaterThan(1);
                final var full = mine(miner, start, end, xid).stream().filter(row -> row.rollback() == 0)
                        .filter(row -> row.operation() == 1 || row.operation() == 3).map(Row::sql).toList();
                assertThat(full).as("three application changes and three audit inserts").hasSize(6);
                assertThat(actual).containsExactlyElementsOf(full);
                try (var result = statement.executeQuery("SELECT VAL FROM " + audit + " ORDER BY VAL")) {
                    final List<String> finalAudit = new ArrayList<>();
                    while (result.next()) {
                        finalAudit.add(result.getString(1));
                    }
                    assertThat(finalAudit).containsExactly("final", "kept", "original");
                }
                buffer.release(committed.get(0));
                assertThat(buffer.completeWindow(end)).isEqualTo(end);
                assertThat(buffer.diskBytes()).isZero();
            }
            finally {
                writer.rollback();
                miner.execute("DROP TABLE " + table, "DROP TABLE " + audit, "DROP TABLE " + padding);
            }
        }
    }

    @ParameterizedTest
    @EnumSource(LogMiningBufferType.class)
    void shouldKeepDdlWhenOnlyLaterDmlIsPartiallyRolledBack(LogMiningBufferType type) throws Exception {
        final var table = DamengTestDatabase.schema() + ".DBZ_DDL_SP_" + UUID.randomUUID().toString().replace("-", "").substring(0, 10);
        try (var miner = new DamengConnection(Configuration.create().with("hosts", DamengTestDatabase.hosts()).with("user", DamengTestDatabase.user())
                .with("password", DamengTestDatabase.password()).build());
                var writer = DriverManager.getConnection(DamengTestDatabase.jdbcUrl(), DamengTestDatabase.user(), DamengTestDatabase.password());
                var statement = writer.createStatement();
                var buffer = new LogMinerTransactionBuffer(type == LogMiningBufferType.MEMORY ? 65536 : 800,
                        8192, 10, directory, 1048576, 0, type, true)) {
            statement.execute("CREATE TABLE " + table + " (ID INT PRIMARY KEY, V INT)");
            statement.execute("INSERT INTO " + table + " VALUES(1,10)");
            statement.execute("INSERT INTO " + table + " VALUES(2,20)");
            try {
                writer.setAutoCommit(false);
                final long start = miner.currentLsn();
                statement.execute("ALTER TABLE " + table + " ADD C INT DEFAULT 7");
                final long ddlEnd = miner.currentLsn();
                final var prefix = mine(miner, start, ddlEnd);
                final var ddl = prefix.stream().filter(row -> row.operation() == 5 && row.sql().contains(table)).findFirst().orElseThrow();
                feedRows(buffer, prefix);
                buffer.completeWindow(ddlEnd);

                final var point = writer.setSavepoint("AFTER_DDL");
                statement.execute("UPDATE " + table + " SET V=111 WHERE ID=1");
                final long changedEnd = miner.currentLsn();
                final var changed = mine(miner, ddlEnd + 1, changedEnd);
                final var discarded = changed.stream().filter(row -> row.operation() == 3).findFirst().orElseThrow();
                assertThat(discarded.rollback()).isZero();
                feedRows(buffer, changed);
                buffer.completeWindow(changedEnd);

                writer.rollback(point);
                statement.execute("UPDATE " + table + " SET V=22 WHERE ID=2");
                writer.commit();
                final long end = miner.currentLsn();
                final var suffix = mine(miner, changedEnd + 1, end);
                assertThat(suffix).anySatisfy(row -> {
                    assertThat(row.xid()).isEqualTo(discarded.xid());
                    assertThat(row.operation()).isEqualTo(36);
                    assertThat(Long.parseLong(row.recordSetId())).isLessThan(Long.parseLong(discarded.recordSetId()));
                });
                feedRows(buffer, suffix);
                final var complete = mine(miner, start, end);
                final var finalDdl = complete.stream().filter(row -> row.lsn() == ddl.lsn()).findFirst().orElseThrow();
                assertThat(finalDdl.rollback()).isZero();
                assertThat(complete.stream().filter(row -> row.lsn() == discarded.lsn())).singleElement()
                        .satisfies(row -> assertThat(row.rollback()).isEqualTo(1));
                final boolean transactionalDdl = "0".equals(System.getProperty("dameng.test.ini.DDL_AUTO_COMMIT", "1"));
                assertThat(ddl.xid().equals(discarded.xid())).isEqualTo(transactionalDdl);
                final var expected = complete.stream().filter(row -> row.rollback() == 0 && (row.operation() == 3 || row.operation() == 5))
                        .map(row -> row.lsn() + ":" + row.sql()).toList();
                assertThat(expected).hasSize(2);
                final List<String> actual = new ArrayList<>();
                final var committed = buffer.committedTransactions();
                for (var tx : committed) {
                    try (var cursor = tx.open()) {
                        for (var row = cursor.next(); row != null; row = cursor.next()) {
                            actual.add(row.lsn() + ":" + row.redo());
                        }
                    }
                }
                assertThat(actual).containsExactlyElementsOf(expected);
                try (var replay = new LogMinerTransactionBuffer(type == LogMiningBufferType.MEMORY ? 65536 : 800,
                        8192, 10, directory.resolve("replay"), 1048576, 0, type, true)) {
                    feedRows(replay, complete);
                    final List<String> replayed = new ArrayList<>();
                    final var replayedTransactions = replay.committedTransactions();
                    for (var tx : replayedTransactions) {
                        try (var cursor = tx.open()) {
                            for (var row = cursor.next(); row != null; row = cursor.next()) {
                                replayed.add(row.lsn() + ":" + row.redo());
                            }
                        }
                    }
                    assertThat(replayed).containsExactlyElementsOf(expected);
                    replayedTransactions.forEach(replay::release);
                    assertThat(replay.completeWindow(end)).isEqualTo(end);
                    assertThat(replay.memoryBytes()).isZero();
                    assertThat(replay.diskBytes()).isZero();
                }
                assertThat(buffer.spilledTransactions()).isEqualTo(type == LogMiningBufferType.MEMORY ? 0 : committed.size());
                committed.forEach(buffer::release);
                assertThat(buffer.completeWindow(end)).isEqualTo(end);
                assertThat(buffer.openTransactions()).isZero();
                assertThat(buffer.bufferedRecords()).isZero();
                assertThat(buffer.memoryBytes()).isZero();
                assertThat(buffer.diskBytes()).isZero();
                miner.query("SELECT ID,V,C FROM " + table + " ORDER BY ID", result -> {
                    assertThat(result.next()).isTrue();
                    assertThat(result.getInt(1)).isEqualTo(1);
                    assertThat(result.getInt(2)).isEqualTo(10);
                    assertThat(result.getInt(3)).isEqualTo(7);
                    assertThat(result.next()).isTrue();
                    assertThat(result.getInt(1)).isEqualTo(2);
                    assertThat(result.getInt(2)).isEqualTo(22);
                    assertThat(result.getInt(3)).isEqualTo(7);
                    assertThat(result.next()).isFalse();
                });
            }
            finally {
                writer.rollback();
                miner.execute("DROP TABLE " + table);
            }
        }
    }

    @ParameterizedTest
    @EnumSource(LogMiningBufferType.class)
    void shouldSeparateFailedDdlRollbackFromTheFollowingCommit(LogMiningBufferType type) throws Exception {
        final var table = DamengTestDatabase.schema() + ".DBZ_DDL_NEXT_" + UUID.randomUUID().toString().replace("-", "").substring(0, 10);
        try (var miner = new DamengConnection(Configuration.create().with("hosts", DamengTestDatabase.hosts()).with("user", DamengTestDatabase.user())
                .with("password", DamengTestDatabase.password()).build());
                var writer = DriverManager.getConnection(DamengTestDatabase.jdbcUrl(), DamengTestDatabase.user(), DamengTestDatabase.password());
                var statement = writer.createStatement();
                var buffer = new LogMinerTransactionBuffer(type == LogMiningBufferType.MEMORY ? 65536 : 800,
                        8192, 10, directory, 1048576, 0, type, true)) {
            statement.execute("CREATE TABLE " + table + " (ID INT PRIMARY KEY, V INT)");
            statement.execute("INSERT INTO " + table + " VALUES(1,10)");
            statement.execute("INSERT INTO " + table + " VALUES(2,20)");
            try {
                writer.setAutoCommit(false);
                final long start = miner.currentLsn();
                assertThatThrownBy(() -> statement.execute("ALTER TABLE " + table + " ADD C INT DEFAULT 1 UNIQUE"))
                        .isInstanceOf(SQLException.class);
                // Do not issue an explicit rollback after the failed statement.
                final long failedEnd = miner.currentLsn();
                final var failed = mine(miner, start, failedEnd);
                final var ddl = failed.stream().filter(row -> row.operation() == 5 && row.sql().contains(table)).findFirst().orElseThrow();
                assertThat(ddl.rollback()).isEqualTo(1);
                assertThat(failed.stream().filter(row -> row.xid().equals(ddl.xid()))).anySatisfy(row -> {
                    assertThat(row.operation()).isEqualTo(36);
                    assertThat(row.rollback()).isEqualTo(1);
                    assertThat(row.recordSetId()).isEqualTo("-1");
                });
                feedRows(buffer, failed);
                assertThat(buffer.committedTransactions()).isEmpty();
                assertThat(buffer.completeWindow(failedEnd)).isEqualTo(failedEnd);
                assertThat(buffer.memoryBytes()).isZero();
                assertThat(buffer.diskBytes()).isZero();

                statement.execute("UPDATE " + table + " SET V=22 WHERE ID=2");
                writer.commit();
                final long end = miner.currentLsn();
                final var suffix = mine(miner, failedEnd + 1, end);
                final var update = suffix.stream().filter(row -> row.operation() == 3).findFirst().orElseThrow();
                assertThat(update.xid()).isNotEqualTo(ddl.xid());
                assertThat(suffix).anySatisfy(row -> {
                    assertThat(row.operation()).isEqualTo(7);
                    assertThat(row.xid()).isEqualTo(update.xid());
                });
                feedRows(buffer, suffix);
                final var committed = buffer.committedTransactions();
                assertThat(committed).singleElement().satisfies(tx -> assertThat(tx.id()).isEqualTo(update.xid()));
                try (var cursor = committed.get(0).open()) {
                    assertThat(cursor.next().redo()).isEqualTo(update.sql());
                    assertThat(cursor.next()).isNull();
                }
                final var complete = mine(miner, start, end);
                assertThat(complete.stream().filter(row -> row.xid().equals(ddl.xid())))
                        .noneSatisfy(row -> assertThat(row.operation()).isEqualTo(7));
                assertThat(complete.stream().filter(row -> row.rollback() == 0 && (row.operation() == 3 || row.operation() == 5)))
                        .containsExactlyElementsOf(suffix.stream().filter(row -> row.operation() == 3).toList());
                committed.forEach(buffer::release);
                assertThat(buffer.completeWindow(end)).isEqualTo(end);
                assertThat(buffer.openTransactions()).isZero();
                assertThat(buffer.bufferedRecords()).isZero();
                assertThat(buffer.memoryBytes()).isZero();
                assertThat(buffer.diskBytes()).isZero();
                miner.query("SELECT * FROM " + table + " ORDER BY ID", result -> {
                    assertThat(result.getMetaData().getColumnCount()).isEqualTo(2);
                    assertThat(result.next()).isTrue();
                    assertThat(result.getInt(2)).isEqualTo(10);
                    assertThat(result.next()).isTrue();
                    assertThat(result.getInt(2)).isEqualTo(22);
                    assertThat(result.next()).isFalse();
                });
            }
            finally {
                writer.rollback();
                miner.execute("DROP TABLE " + table);
            }
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = { false, true })
    void shouldEndThePreviousTransactionBeforeDdl(boolean failedDdl) throws Exception {
        final var table = DamengTestDatabase.schema() + ".DBZ_DDL_PREV_" + UUID.randomUUID().toString().replace("-", "").substring(0, 10);
        try (var miner = new DamengConnection(Configuration.create().with("hosts", DamengTestDatabase.hosts()).with("user", DamengTestDatabase.user())
                .with("password", DamengTestDatabase.password()).build());
                var writer = DriverManager.getConnection(DamengTestDatabase.jdbcUrl(), DamengTestDatabase.user(), DamengTestDatabase.password());
                var statement = writer.createStatement()) {
            statement.execute("CREATE TABLE " + table + " (ID INT PRIMARY KEY, V INT)");
            statement.execute("INSERT INTO " + table + " VALUES(1,10)");
            statement.execute("INSERT INTO " + table + " VALUES(2,20)");
            try {
                writer.setAutoCommit(false);
                final long start = miner.currentLsn();
                statement.execute("UPDATE " + table + " SET V=11 WHERE ID=1");
                final var point = writer.setSavepoint("BEFORE_DDL");
                if (failedDdl) {
                    assertThatThrownBy(() -> statement.execute("ALTER TABLE " + table + " ADD C INT DEFAULT 1 UNIQUE"))
                            .isInstanceOf(SQLException.class);
                }
                else {
                    statement.execute("ALTER TABLE " + table + " ADD C INT DEFAULT 7");
                }
                assertThatThrownBy(() -> writer.rollback(point)).isInstanceOfSatisfying(SQLException.class,
                        failure -> assertThat(failure.getErrorCode()).isEqualTo(-2121));
                statement.execute("UPDATE " + table + " SET V=22 WHERE ID=2");
                writer.commit();
                final long end = miner.currentLsn();
                final var complete = mine(miner, start, end);
                final var first = complete.stream().filter(row -> row.operation() == 3).findFirst().orElseThrow();
                final var ddl = complete.stream().filter(row -> row.operation() == 5 && row.sql().contains(table)).findFirst().orElseThrow();
                assertThat(first.xid()).isNotEqualTo(ddl.xid());
                assertThat(complete).anySatisfy(row -> {
                    assertThat(row.operation()).isEqualTo(7);
                    assertThat(row.xid()).isEqualTo(first.xid());
                    assertThat(row.lsn()).isLessThan(ddl.lsn());
                });
                assertThat(ddl.rollback()).isEqualTo(failedDdl ? 1 : 0);
                final var ddlTransaction = complete.stream().filter(row -> row.xid().equals(ddl.xid())).toList();
                if (failedDdl) {
                    assertThat(ddlTransaction).noneSatisfy(row -> assertThat(row.operation()).isEqualTo(7));
                    assertThat(ddlTransaction).anySatisfy(row -> {
                        assertThat(row.operation()).isEqualTo(36);
                        assertThat(row.rollback()).isEqualTo(1);
                        assertThat(row.recordSetId()).isEqualTo("-1");
                    });
                }
                else {
                    assertThat(ddlTransaction).anySatisfy(row -> assertThat(row.operation()).isEqualTo(7));
                }
                miner.query("SELECT * FROM " + table + " ORDER BY ID", result -> {
                    assertThat(result.getMetaData().getColumnCount()).isEqualTo(failedDdl ? 2 : 3);
                    assertThat(result.next()).isTrue();
                    assertThat(result.getInt(2)).isEqualTo(11);
                    assertThat(result.next()).isTrue();
                    assertThat(result.getInt(2)).isEqualTo(22);
                    assertThat(result.next()).isFalse();
                });
            }
            finally {
                writer.rollback();
                miner.execute("DROP TABLE " + table);
            }
        }
    }

    private void feedRows(LogMinerTransactionBuffer buffer, List<Row> rows) {
        buffer.beginWindow();
        for (var row : rows) {
            if (!row.xid().isEmpty()) {
                buffer.add(new LogMinerRow(row.lsn(), row.startLsn(), row.commitLsn(), row.xid(), row.operation(), row.rollback(),
                        null, null, null, row.sql(), row.recordSetId(), 0, 0, Instant.EPOCH));
            }
        }
        buffer.finishWindow();
    }

    private void feedTransaction(LogMinerTransactionBuffer buffer, List<Row> rows, String xid) {
        buffer.beginWindow();
        for (var row : rows) {
            if (xid.equals(row.xid())) {
                buffer.add(new LogMinerRow(row.lsn(), row.startLsn(), row.commitLsn(), xid, row.operation(), row.rollback(),
                        null, null, null, row.sql(), row.recordSetId(), 0, 0, Instant.EPOCH));
            }
        }
        buffer.finishWindow();
    }

    private record Row(long lsn, long startLsn, long commitLsn, String xid, int operation, int rollback, String sql, String recordSetId) {
    }
}
