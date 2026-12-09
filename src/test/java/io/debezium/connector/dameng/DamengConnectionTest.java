/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.dameng;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.contains;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.reset;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.DatabaseMetaData;
import java.sql.ResultSet;
import java.sql.ResultSetMetaData;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.sql.Types;
import java.time.LocalDateTime;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;

import org.apache.kafka.connect.errors.ConnectException;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import io.debezium.connector.dameng.DamengConnection.ArchiveLogFile;
import io.debezium.connector.dameng.logminer.LogMinerRow;
import io.debezium.jdbc.JdbcConfiguration;
import io.debezium.jdbc.JdbcConnection.ResultSetConsumer;
import io.debezium.jdbc.JdbcConnection.ResultSetMapper;
import io.debezium.jdbc.JdbcConnection.StatementPreparer;
import io.debezium.relational.Column;
import io.debezium.relational.TableId;

class DamengConnectionTest {
    @Test
    void shouldDiscardAnUnstableSampleAndKeepTheStoredGeneration() throws SQLException {
        final var generations = new long[]{ 2, 3, 3, 3, 3, 4 };
        final var connection = recoveryConnection(mock(ResultSet.class), generations);
        final var offset = recoveryOffset();
        assertThatThrownBy(() -> connection.readRecoveryState(offset, 8192, 10))
                .isInstanceOfSatisfying(SQLException.class, e -> assertThat(e.getSQLState()).isEqualTo("08006"));
        assertThat(offset.getOffset()).doesNotContainKey("startup_count");
        final var current = connection.readRecoveryState(offset, 8192, 10);
        connection.validateRecoveryGeneration(current);
        assertThat(offset.getOffset().get("startup_count")).isEqualTo(3L);
        assertThatThrownBy(() -> connection.validateRecoveryGeneration(current))
                .isInstanceOfSatisfying(SQLException.class, e -> assertThat(e.getSQLState()).isEqualTo("08006"));
    }

    @Test
    void shouldFailPermanentlyOnGenerationRegressionOrAReplacedDatabase() throws SQLException {
        final var connection = recoveryConnection(mock(ResultSet.class), 3, 3, 2);
        final var state = connection.readRecoveryState(recoveryOffset(), 8192, 10);
        assertThatThrownBy(() -> connection.validateRecoveryGeneration(state)).isInstanceOf(ConnectException.class).hasMessageContaining("STARTUP_COUNT");
        final var replaced = recoveryGeneration(4);
        when(replaced.getLong(1)).thenReturn(22L);
        doAnswer(invocation -> invocation.<ResultSetMapper<Object>> getArgument(1).apply(replaced)).when(connection).queryAndMap(contains("GV$INSTANCE"), any());
        assertThatThrownBy(() -> connection.validateRecoveryGeneration(state)).isInstanceOf(ConnectException.class).hasMessageContaining("DB_MAGIC");
    }

    @Test
    void shouldResampleAfterASessionChangeDuringSamplingButAcceptReconnectsAtWindowBoundaries() throws SQLException {
        final var connection = recoveryConnection(mock(ResultSet.class), 3);
        final var offset = recoveryOffset();
        doReturn(mock(Connection.class), mock(Connection.class)).when(connection).connection();
        assertThatThrownBy(() -> connection.readRecoveryState(offset, 8192, 10))
                .isInstanceOfSatisfying(SQLException.class, e -> assertThat(e.getSQLState()).isEqualTo("08006"));
        assertThat(offset.getOffset()).doesNotContainKey("startup_count");
        final var state = connection.readRecoveryState(offset, 8192, 10);
        doReturn(mock(Connection.class)).when(connection).connection();
        connection.validateRecoveryGeneration(state);
        assertThat(offset.getOffset().get("startup_count")).isEqualTo(3L);
    }

    @Test
    void shouldRequireCompleteDatabaseStartupInformationForRecovery() throws SQLException {
        final var generation = recoveryGeneration(2);
        when(generation.getTimestamp(6)).thenReturn(null);
        final var connection = recoveryConnection(mock(ResultSet.class), 2);
        doAnswer(invocation -> invocation.<ResultSetMapper<Object>> getArgument(1).apply(generation)).when(connection).queryAndMap(contains("GV$INSTANCE"), any());
        assertThatThrownBy(() -> connection.readRecoveryState(recoveryOffset(), 8192, 10)).isInstanceOf(SQLException.class).hasMessageContaining("LAST_STARTUP_TIME");
    }

    @Test
    void shouldPropagateViewFailureAndTreatSuccessfulEmptyAndInvalidResultsDifferently() throws SQLException {
        final var rows = mock(ResultSet.class);
        final var connection = recoveryConnection(rows, 2);
        final var offset = recoveryOffset();
        final var denied = new SQLException("Permission denied", "42000");
        when(rows.next()).thenThrow(denied);
        assertThatThrownBy(() -> connection.readRecoveryState(offset, 8192, 10)).isSameAs(denied);
        assertThat(offset.getOffset()).doesNotContainKey("startup_count");
        reset(rows);
        when(rows.next()).thenReturn(true, false);
        assertThatThrownBy(() -> connection.readRecoveryState(offset, 8192, 10)).isInstanceOf(SQLException.class).hasMessageContaining("TRX_ID");
        assertThat(offset.getOffset()).doesNotContainKey("startup_count");
        assertThat(connection.readRecoveryState(offset, 8192, 10).reservedBytes()).isZero();
        assertThat(offset.getOffset().get("startup_count")).isEqualTo(2L);
    }

    @Test
    void shouldReserveBoundedMemoryAndUseOnlyAdmittedPositiveKeys() throws SQLException {
        final var rows = mock(ResultSet.class);
        when(rows.next()).thenReturn(true, true, false);
        when(rows.getLong(1)).thenReturn(12075L, 12076L);
        when(rows.getLong(2)).thenReturn(100L, 105L);
        final var state = recoveryConnection(rows, 2).readRecoveryState(recoveryOffset(), 8192, 1);
        assertThat(state.reservedBytes()).isBetween(1L, 4096L);
        assertThat(state.skip(new LogMinerRow(100, 0, 0, "2F2B", 6, 0, null, null, null, null, "1", 0, 0, null))).isTrue();
        assertThat(state.skip(new LogMinerRow(105, 0, 0, "2F2C", 6, 0, null, null, null, null, "1", 0, 0, null))).isFalse();
    }

    @Test
    void shouldMatchAllRawXidBitsAndAcceptTheDriverStandaloneRoleSentinel() throws SQLException {
        final var rows = mock(ResultSet.class);
        when(rows.next()).thenReturn(true, false);
        when(rows.getLong(1)).thenReturn(-2L);
        when(rows.getLong(2)).thenReturn(100L);
        final var connection = recoveryConnection(rows, 2);
        doAnswer(invocation -> {
            final var result = recoveryGeneration(2);
            when(result.getString(5)).thenReturn("NULL");
            return invocation.<ResultSetMapper<Object>> getArgument(1).apply(result);
        }).when(connection).queryAndMap(contains("GV$INSTANCE"), any());
        final var state = connection.readRecoveryState(recoveryOffset(), 8192, 10);
        assertThat(state.skip(new LogMinerRow(100, 0, 0, "FFFFFFFFFFFFFFFE", 6, 0, null, null, null, null, "1", 0, 0, null))).isTrue();
    }

    @Test
    void shouldRejectUnverifiedRecoveryTopologiesAndCompatibility() throws SQLException {
        final var rows = mock(ResultSet.class);
        final var connection = recoveryConnection(rows, 2);
        final var generation = recoveryGeneration(2);
        doAnswer(invocation -> invocation.<ResultSetMapper<Object>> getArgument(1).apply(generation))
                .when(connection).queryAndMap(contains("GV$INSTANCE"), any());
        when(generation.getString(5)).thenReturn("Control node");
        assertThatThrownBy(() -> connection.readRecoveryState(recoveryOffset(), 8192, 10)).hasMessageContaining("single-instance");
        when(generation.getString(5)).thenReturn(null);
        when(generation.next()).thenReturn(true, true, false);
        assertThatThrownBy(() -> connection.readRecoveryState(recoveryOffset(), 8192, 10)).hasMessageContaining("single-instance");
        doReturn("2").when(connection).getIniParameter("COMPATIBLE_MODE");
        assertThatThrownBy(() -> connection.readRecoveryState(recoveryOffset(), 8192, 10)).hasMessageContaining("COMPATIBLE_MODE");
    }

    @ParameterizedTest
    @ValueSource(booleans = { false, true })
    void shouldUseRecoveryEvidenceOnlyFromTheCurrentWritableMember(boolean standby) throws SQLException {
        final var keys = mock(ResultSet.class);
        when(keys.next()).thenReturn(true, false);
        when(keys.getLong(1)).thenReturn(12075L);
        when(keys.getLong(2)).thenReturn(100L);
        final var connection = recoveryConnection(keys, 2);
        final var identity = new DamengDatabaseIdentity(1, 10, 300, List.of(
                new DamengDatabaseIdentity.OpenRecord("open", java.time.Instant.EPOCH, 10, 0)), standby ? 11 : 10);
        doReturn(identity).when(connection).primaryStandbyIdentity();
        doReturn(standby).when(connection).isStandbyMining();
        doReturn(identity).when(connection).readPrimaryStandbyIdentity();
        final var observation = new AtomicInteger();
        doAnswer(call -> {
            final var generation = recoveryGeneration(observation.incrementAndGet() <= 2 ? 2 : 3);
            when(generation.getString(3)).thenReturn(standby ? "STANDBY" : "PRIMARY");
            when(generation.getLong(1)).thenReturn(identity.readingDatabaseMagic());
            return call.<ResultSetMapper<Object>> getArgument(1).apply(generation);
        }).when(connection).queryAndMap(contains("V$INSTANCE I"), any());
        final var offset = recoveryOffset();
        offset.validatePrimaryStandbyIdentity(identity);
        if (standby) {
            assertThatThrownBy(() -> connection.readRecoveryState(offset, 8192, 10)).hasMessageContaining("current primary");
            verify(keys, never()).next();
            return;
        }
        final var state = connection.readRecoveryState(offset, 8192, 10);
        assertThat(state.skip(new LogMinerRow(100, 0, 0, "2F2B", 6, 0, null, null, null, null, "1", 0, 0, null))).isTrue();
        assertThat(offset.getOffset().get(DamengOffsetContext.PRIMARY_OPEN_GUID_KEY)).isEqualTo("open");
        assertThat(offset.getOffset()).doesNotContainKey("startup_count");
        assertThatThrownBy(() -> connection.validateRecoveryGeneration(state))
                .isInstanceOfSatisfying(SQLException.class, e -> assertThat(e.getSQLState()).isEqualTo("08006"));
    }

    private static DamengOffsetContext recoveryOffset() {
        return new DamengOffsetContext(new DamengConnectorConfig(DamengTestConfiguration.configuration().build()), 100);
    }

    private static ResultSet recoveryGeneration(long count) throws SQLException {
        final var rows = mock(ResultSet.class);
        when(rows.next()).thenReturn(true, false);
        when(rows.getLong(1)).thenReturn(11L);
        when(rows.getLong(2)).thenReturn(count);
        when(rows.getString(3)).thenReturn("NORMAL");
        when(rows.getString(4)).thenReturn("OPEN");
        when(rows.getTimestamp(6)).thenReturn(Timestamp.valueOf("2026-12-09 10:00:00"));
        return rows;
    }

    private static DamengConnection recoveryConnection(ResultSet keys, long... counts) throws SQLException {
        final var connection = validConnection();
        doReturn(mock(Connection.class)).when(connection).connection();
        doReturn(300L).when(connection).currentLsn();
        final var observation = new AtomicInteger();
        doAnswer(invocation -> invocation.<ResultSetMapper<Object>> getArgument(1).apply(
                recoveryGeneration(counts[Math.min(observation.getAndIncrement(), counts.length - 1)])))
                .when(connection).queryAndMap(contains("GV$INSTANCE"), any());
        doAnswer(invocation -> invocation.<ResultSetMapper<Object>> getArgument(2).apply(keys))
                .when(connection).prepareQueryAndMap(contains("V$RECV_ROLLBACK_TRX"), any(StatementPreparer.class), any());
        return connection;
    }

    @ParameterizedTest
    @ValueSource(ints = { Types.OTHER, Types.BLOB, Types.VARBINARY, Types.VARCHAR })
    void shouldNormalizeJsonbMetadataAndReadSnapshotAsText(int jdbcType) throws SQLException {
        try (var connection = spy(new DamengConnection(JdbcConfiguration.create().with("hosts", "localhost:5236").build()))) {
            doReturn("1").when(connection).getCaseSensitiveFlag();
            final var metadata = mock(ResultSet.class);
            when(metadata.getString(4)).thenReturn("DOC");
            when(metadata.getString(6)).thenReturn("JSONB");
            when(metadata.getInt(5)).thenReturn(jdbcType);
            final var column = connection.readTableColumn(metadata, new TableId(null, "APP", "T"), null).orElseThrow().create();
            assertThat(column.jdbcType()).isEqualTo(Types.OTHER);
            assertThat(column.typeName()).isEqualTo("JSONB");
            final var rows = mock(ResultSet.class);
            when(rows.getString(1)).thenReturn("{\"name\":\"1\"}");
            assertThat(connection.getColumnValue(rows, 1, column, null)).isEqualTo("{\"name\":\"1\"}");
            when(rows.getString(1)).thenReturn(null);
            assertThat(connection.getColumnValue(rows, 1, column, null)).isNull();
            verify(rows, never()).getBytes(1);
        }
    }

    @Test
    void shouldNormalizeJdbcTextToTheHistoricalLobType() throws SQLException {
        final var connection = spy(new DamengConnection(JdbcConfiguration.create().with("hosts", "localhost:5236").build()));
        doReturn("1").when(connection).getCaseSensitiveFlag();
        final var metadata = mock(ResultSet.class);
        when(metadata.getString(4)).thenReturn("VALUE");
        when(metadata.getString(6)).thenReturn("TEXT");
        when(metadata.getInt(5)).thenReturn(Types.LONGVARCHAR);
        final var column = connection.readTableColumn(metadata, new TableId(null, "APP", "T"), null).orElseThrow().create();
        assertThat(column.jdbcType()).isEqualTo(Types.CLOB);
        assertThat(column.typeName()).isEqualTo("TEXT");
    }

    @ParameterizedTest
    @CsvSource({ "NUMBER,3", "DOUBLE,6", "FLOAT,6" })
    void shouldDistinguishDecimalAndBinaryStorageBehindTheJdbcFloatCode(String physicalType, int jdbcType) throws SQLException {
        final var connection = spy(new DamengConnection(JdbcConfiguration.create().with("hosts", "localhost:5236").build()));
        doReturn("1").when(connection).getCaseSensitiveFlag();
        final var metadata = mock(ResultSet.class);
        when(metadata.getString(4)).thenReturn("F");
        when(metadata.getString(6)).thenReturn("FLOAT");
        when(metadata.getInt(5)).thenReturn(Types.FLOAT);
        when(metadata.getInt(7)).thenReturn(53);
        final var storedType = mock(ResultSet.class);
        when(storedType.next()).thenReturn(true);
        when(storedType.getString(1)).thenReturn(physicalType);
        doAnswer(invocation -> {
            invocation.<ResultSetConsumer> getArgument(2).accept(storedType);
            return connection;
        }).when(connection).prepareQuery(anyString(), any(StatementPreparer.class), any(ResultSetConsumer.class));
        final var column = connection.readTableColumn(metadata, new TableId(null, "APP", "NUMBERS"), null).orElseThrow().create();
        assertThat(column.jdbcType()).isEqualTo(jdbcType);
        assertThat(column.length()).isEqualTo(53);
        assertThat(column.scale()).isEmpty();
        if (jdbcType == Types.DECIMAL) {
            final var rows = mock(ResultSet.class);
            final var value = new BigDecimal("12345678901234567890.123456789");
            when(rows.getObject(1)).thenReturn(value);
            assertThat(connection.getColumnValue(rows, 1, column, null)).isEqualTo(value);
            verify(rows, never()).getDouble(1);
        }
        when(storedType.next()).thenReturn(false);
        assertThatThrownBy(() -> connection.readTableColumn(metadata, new TableId(null, "APP", "NUMBERS"), null))
                .hasMessageContaining("Cannot resolve physical numeric type");
    }

    @Test
    void shouldRetainOracleDateTimeAndEraWhenTheDriverDisplaysOnlyTheDate() throws SQLException {
        final var connection = new DamengConnection(JdbcConfiguration.create().with("hosts", "localhost:5236").build());
        final var rows = mock(ResultSet.class);
        final var metadata = mock(ResultSetMetaData.class);
        when(rows.getMetaData()).thenReturn(metadata);
        when(metadata.getColumnType(1)).thenReturn(Types.DATE);
        final var column = Column.editor().name("D").jdbcType(Types.TIMESTAMP).type("TIMESTAMP").scale(0).create();
        final var stored = LocalDateTime.of(-1, 1, 1, 12, 34, 56);
        when(rows.getObject(1, LocalDateTime.class)).thenReturn(stored);
        assertThat(connection.getColumnValue(rows, 1, column, null)).isEqualTo(stored);
        verify(rows, never()).getString(1);
        when(rows.getObject(1, LocalDateTime.class)).thenReturn(null);
        assertThat(connection.getColumnValue(rows, 1, column, null)).isNull();
        when(metadata.getColumnType(1)).thenReturn(Types.TIMESTAMP);
        when(rows.getString(1)).thenReturn("-0001-01-01 12:34:56");
        assertThat(connection.getColumnValue(rows, 1, column, null)).isEqualTo(stored);
    }

    @Test
    void shouldCanonicalizeMetadataNamesAndPrimaryKeysWithoutChangingDefaults() throws SQLException {
        final var connection = spy(new DamengConnection(JdbcConfiguration.create().with("hosts", "localhost:5236").build()));
        doReturn("0").when(connection).getCaseSensitiveFlag();
        final var id = new TableId(null, "APP", "MIXED");
        assertThat(connection.createTableId("DAMENG", "app", "MiXeD")).isEqualTo(id);
        assertThat(connection.createTableId(null, null, "表")).isEqualTo(new TableId(null, null, "表"));
        final var metadata = mock(DatabaseMetaData.class);
        doReturn(List.of("Id")).when(connection).readPrimaryKeyNames(metadata, id);
        assertThat(connection.readPrimaryKeyOrUniqueIndexNames(metadata, id)).containsExactly("ID");
        final var column = mock(java.sql.ResultSet.class);
        when(column.getString(4)).thenReturn("MiXeD");
        when(column.getString(6)).thenReturn("VARCHAR");
        when(column.getInt(5)).thenReturn(java.sql.Types.VARCHAR);
        when(column.getString(13)).thenReturn("'aBc'");
        assertThat(connection.readTableColumn(column, id, (catalog, schema, table, name) -> name.equals("MIXED")))
                .hasValueSatisfying(editor -> {
                    assertThat(editor.name()).isEqualTo("MIXED");
                    assertThat(editor.create().defaultValueExpression()).contains("'aBc'");
                });
        assertThat(connection.readTableColumn(column, id, (catalog, schema, table, name) -> name.equals("OTHER"))).isEmpty();
        verify(connection, org.mockito.Mockito.times(1)).getCaseSensitiveFlag();
    }

    @Test
    void shouldFailMetadataDiscoveryWhenTheCaseFlagCannotBeRead() throws SQLException {
        final var connection = spy(new DamengConnection(JdbcConfiguration.create().with("hosts", "localhost:5236").build()));
        doThrow(new SQLException("unavailable")).when(connection).getCaseSensitiveFlag();
        assertThatThrownBy(() -> connection.createTableId(null, "APP", "T"))
                .hasMessageContaining("Cannot determine Dameng identifier case semantics");
    }

    @Test
    void shouldReadTheDatabaseVersionFromStandardJdbcMetadata() throws SQLException {
        final var connection = spy(new DamengConnection(JdbcConfiguration.create().with("hosts", "localhost:5236").build()));
        final var jdbc = mock(Connection.class);
        final var metadata = mock(DatabaseMetaData.class);
        doReturn(jdbc).when(connection).connection();
        when(jdbc.getMetaData()).thenReturn(metadata);
        when(metadata.getDatabaseProductName()).thenReturn("DM DBMS");
        when(metadata.getDatabaseProductVersion()).thenReturn("8.1.3.162");
        when(metadata.getDatabaseMajorVersion()).thenReturn(8);
        when(metadata.getDatabaseMinorVersion()).thenReturn(1);

        assertThat(connection.getDatabaseVersion()).isEqualTo(new DamengDatabaseVersion("DM DBMS", "8.1.3.162", 8, 1));
    }

    @Test
    void shouldUseOnlyDeclaredPrimaryKeysForSnapshotEventKeys() throws SQLException {
        final var connection = spy(new DamengConnection(JdbcConfiguration.create().with("hosts", "localhost:5236").build()));
        final var metadata = mock(DatabaseMetaData.class);
        final var tableId = new TableId(null, "APP", "WITHOUT_PK");
        doReturn(List.of()).when(connection).readPrimaryKeyNames(metadata, tableId);
        doReturn("1").when(connection).getCaseSensitiveFlag();
        assertThat(connection.readPrimaryKeyOrUniqueIndexNames(metadata, tableId)).isEmpty();
        verify(connection, never()).readTableUniqueIndices(metadata, tableId);

        doReturn(List.of("ID")).when(connection).readPrimaryKeyNames(metadata, tableId);
        assertThat(connection.readPrimaryKeyOrUniqueIndexNames(metadata, tableId)).containsExactly("ID");
    }

    @ParameterizedTest
    @ValueSource(strings = { "0", "2", "4", "7" })
    void shouldIgnoreVarcharLengthUnitInAllModes(String mode) throws SQLException {
        final var connection = validConnection();
        doReturn(mode).when(connection).getIniParameter("COMPATIBLE_MODE");
        doReturn("0").when(connection).getIniParameter("FLOAT_MODE");
        doReturn("0").when(connection).getIniParameter("ORA_DATE_FMT");
        doReturn("1").when(connection).getIniParameter("MY_STRICT_TABLES");
        final var initial = connection.getCompatibilityEnvironment();
        final var config = new DamengConnectorConfig(DamengTestConfiguration.configuration().build());
        final var offset = new DamengOffsetContext(config, 100);
        offset.validateCompatibilityEnvironment(initial);
        final var recovered = new DamengOffsetContext.Loader(config).load(offset.getOffset());
        for (var value : java.util.Arrays.asList(null, "", "0", "1", "2", "unknown")) {
            doReturn(value).when(connection).getIniParameter("LENGTH_IN_CHAR");
            final var observed = connection.getCompatibilityEnvironment();
            assertThat(observed.parameters()).doesNotContainKey("LENGTH_IN_CHAR");
            assertThat(observed).isEqualTo(initial);
            recovered.validateCompatibilityEnvironment(observed);
        }
        verify(connection, never()).getIniParameter("LENGTH_IN_CHAR");
    }

    @Test
    void shouldUseTheRegisteredProfileToConstructTheHistoricalDdlParser() throws SQLException {
        final var connection = validConnection();
        doReturn(StandardCharsets.UTF_8).when(connection).getDatabaseCharset();
        final var tables = new io.debezium.relational.Tables();
        connection.createDdlParser().parse("CREATE TABLE APP.T (D DATE, C CHAR(8), N NCHAR(8))", tables, "APP");
        final var table = tables.forTable(new TableId(null, "APP", "T"));
        assertThat(table.columnWithName("D").jdbcType()).isEqualTo(java.sql.Types.DATE);
        assertThat(table.columnWithName("C").typeExpression()).isEqualTo("CHAR(8 BYTE)");
        assertThat(table.columnWithName("N").typeExpression()).isEqualTo("NCHAR(8 BYTE)");
        assertThat(connection.getCompatibilityEnvironment().parameters()).doesNotContainKey("LENGTH_IN_CHAR");
    }

    @Test
    void shouldPropagateParameterQueryFailuresWithoutSubstitutingDefaults() throws SQLException {
        final var connection = validConnection();
        final var failure = new SQLException("permission denied", "28000");
        doThrow(failure).when(connection).getIniParameter("NUMBER_MODE");
        assertThatThrownBy(connection::getCompatibilityEnvironment).isSameAs(failure);
        doReturn("0").when(connection).getIniParameter("NUMBER_MODE");
        doReturn("0").when(connection).getIniParameter("BACKSLASH_ESCAPE");
        doReturn("0").when(connection).getIniParameter("NESTED_C_STYLE_COMMENT");
        doReturn(null).when(connection).getIniParameter("NLS_LENGTH_SEMANTICS");
        assertThat(connection.getCompatibilityEnvironment().parameters()).doesNotContainKey("NLS_LENGTH_SEMANTICS");
    }

    @Test
    void validatesRestartRetentionWithoutRequiringCurrentRedoToBeArchived() throws SQLException {
        final var connection = archiveConnection(List.of(log("a", 50, 100, 11, 0)));
        doReturn(200L).when(connection).currentLsn();
        final var config = new DamengConnectorConfig(DamengTestConfiguration.configuration().build());
        assertThat(connection.validateLogPosition(null, new DamengOffsetContext(config, 50), config)).isTrue();
        assertThat(connection.validateLogPosition(null, new DamengOffsetContext(config, 150), config)).isTrue();
        assertThat(connection.validateLogPosition(null, new DamengOffsetContext(config, 200), config)).isTrue();
        assertThat(connection.validateLogPosition(null, new DamengOffsetContext(config, 49), config)).isFalse();
        assertThat(connection.validateLogPosition(null, new DamengOffsetContext(config, 201), config)).isFalse();
        doReturn(List.of()).when(connection).readArchiveLogFiles();
        assertThat(connection.validateLogPosition(null, new DamengOffsetContext(config, 150), config)).isFalse();
    }

    private static ArchiveLogFile log(String name, long first, long last, long magic, long previous) {
        return new ArchiveLogFile(name, first, last, magic, previous);
    }

    private static DamengConnection archiveConnection(List<ArchiveLogFile> logs) throws SQLException {
        final var connection = spy(new DamengConnection(JdbcConfiguration.create().with("hosts", "localhost:5236").build()));
        doReturn(logs).when(connection).readArchiveLogFiles();
        doReturn(11L).when(connection).databaseMagic();
        return connection;
    }

    @ParameterizedTest
    @CsvSource({ "3,escaped", "4,raw" })
    void shouldObserveNativeBackslashSemanticsAndTrackThemInTheSignature(String length, String semantics) throws SQLException {
        final var connection = validConnection();
        doReturn("1").when(connection).getIniParameter("BACKSLASH_ESCAPE");
        final var rows = mock(ResultSet.class);
        when(rows.next()).thenReturn(true);
        when(rows.getString(1)).thenReturn(length);
        doAnswer(invocation -> {
            assertThat((String) invocation.getArgument(0)).isEqualTo("SELECT LENGTH('a\\nb') FROM DUAL");
            return ((io.debezium.jdbc.JdbcConnection.ResultSetMapper<?>) invocation.getArgument(1)).apply(rows);
        }).when(connection).queryAndMap(anyString(), any());
        final var environment = connection.getCompatibilityEnvironment();
        assertThat(environment.parameter("NATIVE_BACKSLASH_SEMANTICS")).isEqualTo(semantics);
        assertThat(environment.signature()).contains("NATIVE_BACKSLASH_SEMANTICS", semantics);
        when(rows.getString(1)).thenReturn("5");
        assertThatThrownBy(connection::getCompatibilityEnvironment).isInstanceOf(SQLException.class).hasMessageContaining("literal length was 5");
        when(rows.next()).thenReturn(false);
        assertThatThrownBy(connection::getCompatibilityEnvironment).isInstanceOf(SQLException.class).hasMessageContaining("Cannot determine");
    }

    @ParameterizedTest
    @CsvSource({ "6,decimal", "7,binary", "2,decimal", "3,decimal" })
    void shouldObserveNativeRealSemanticsWithoutChangingTheDatabase(int jdbcType, String semantics) throws SQLException {
        final var connection = validConnection();
        doReturn("1").when(connection).getIniParameter("NUMBER_MODE");
        final var rows = mock(ResultSet.class);
        final var metadata = mock(ResultSetMetaData.class);
        when(rows.getMetaData()).thenReturn(metadata);
        when(metadata.getColumnType(1)).thenReturn(jdbcType);
        doAnswer(invocation -> {
            assertThat((String) invocation.getArgument(0)).isEqualTo("SELECT CAST(NULL AS REAL) FROM DUAL");
            return ((io.debezium.jdbc.JdbcConnection.ResultSetMapper<?>) invocation.getArgument(1)).apply(rows);
        }).when(connection).queryAndMap(anyString(), any());
        final var environment = connection.getCompatibilityEnvironment();
        assertThat(environment.parameter("NATIVE_REAL_SEMANTICS")).isEqualTo(semantics);
        assertThat(environment.signature()).contains("NATIVE_REAL_SEMANTICS", semantics);
        when(metadata.getColumnType(1)).thenReturn(Types.VARCHAR);
        assertThatThrownBy(connection::getCompatibilityEnvironment).isInstanceOf(SQLException.class).hasMessageContaining("REAL semantics");
    }

    @ParameterizedTest
    @ValueSource(strings = { "0", "4", "7" })
    void shouldIgnoreOracleDateFormatOutsideOracleMode(String mode) throws SQLException {
        final var connection = validConnection();
        doReturn(mode).when(connection).getIniParameter("COMPATIBLE_MODE");
        doReturn("0").when(connection).getIniParameter("FLOAT_MODE");
        doReturn("1").when(connection).getIniParameter("MY_STRICT_TABLES");
        final var initial = connection.getCompatibilityEnvironment();
        final var config = new DamengConnectorConfig(DamengTestConfiguration.configuration().build());
        final var offset = new DamengOffsetContext(config, 100);
        offset.validateCompatibilityEnvironment(initial);
        final var recovered = new DamengOffsetContext.Loader(config).load(offset.getOffset());
        for (var value : java.util.Arrays.asList(null, "", "0", "1", "2", "unknown")) {
            doReturn(value).when(connection).getIniParameter("ORA_DATE_FMT");
            final var observed = connection.getCompatibilityEnvironment();
            assertThat(observed.parameters()).doesNotContainKey("ORA_DATE_FMT");
            assertThat(observed).isEqualTo(initial);
            recovered.validateCompatibilityEnvironment(observed);
        }
        verify(connection, never()).getIniParameter("ORA_DATE_FMT");
    }

    private static DamengConnection validConnection() throws SQLException {
        final var connection = spy(new DamengConnection(JdbcConfiguration.create().with("hosts", "localhost:5236").build()));
        doReturn(true).when(connection).isArchiveModeEnabled();
        doReturn("2").when(connection).getIniParameter("RLOG_APPEND_LOGIC");
        doReturn("1").when(connection).getIniParameter("RLOG_IGNORE_TABLE_SET");
        doReturn("0").when(connection).getIniParameter("RLOG_LLOG_COMPRESS");
        doReturn("0").when(connection).getIniParameter("COMPATIBLE_MODE");
        doReturn("0").when(connection).getIniParameter("NUMBER_MODE");
        doReturn("0").when(connection).getIniParameter("BACKSLASH_ESCAPE");
        doReturn("0").when(connection).getIniParameter("NESTED_C_STYLE_COMMENT");
        doReturn("BYTE").when(connection).getIniParameter("NLS_LENGTH_SEMANTICS");
        doReturn("0").when(connection).getIniParameter("NVARCHAR_LENGTH_IN_CHAR");
        doReturn(null).when(connection).getIniParameter("IDENTIFIER_MODE");
        doReturn("1").when(connection).getCaseSensitiveFlag();
        return connection;
    }
}
