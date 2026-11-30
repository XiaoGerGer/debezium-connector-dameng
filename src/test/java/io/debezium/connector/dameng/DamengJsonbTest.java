/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.dameng;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.nio.charset.StandardCharsets;
import java.sql.Types;
import java.util.HexFormat;

import org.apache.kafka.connect.data.Field;
import org.apache.kafka.connect.data.Schema;
import org.apache.kafka.connect.errors.DataException;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;

import io.debezium.connector.dameng.antlr.DamengDdlParser;
import io.debezium.connector.dameng.compatibility.DamengIdentifierRules;
import io.debezium.connector.dameng.compatibility.DamengTypeRules;
import io.debezium.connector.dameng.logminer.parser.LogMinerDmlParser;
import io.debezium.connector.dameng.logminer.parser.LogMinerDmlParser.SqlExpression;
import io.debezium.relational.Column;
import io.debezium.relational.TableId;
import io.debezium.relational.Tables;
import io.debezium.relational.ValueConverter;
import io.debezium.relational.history.JsonTableChangeSerializer;
import io.debezium.relational.history.TableChanges;

class DamengJsonbTest {
    private static final String HEX = "F1D83401000000C0CAE21E060000000001000020100000B0010000306E616D6531";
    private static final TableId ID = new TableId(null, "APP", "T");
    private final DamengValueConverters converters = new DamengValueConverters(
            new DamengConnectorConfig(DamengTestConfiguration.configuration().build()));

    @ParameterizedTest
    @EnumSource(DamengTypeRules.class)
    void shouldPreserveJsonbTypeThroughDdlAndHistory(DamengTypeRules rules) {
        final var parser = new DamengDdlParser(StandardCharsets.UTF_8, true, false, false,
                false, new DamengIdentifierRules(false), rules);
        final var tables = new Tables();
        parser.parse("CREATE TABLE APP.T(ID INT PRIMARY KEY, DOC jsonb); "
                + "ALTER TABLE APP.T ADD SECOND_DOC JSONB; ALTER TABLE APP.T MODIFY DOC JSONB", tables, "APP");
        final var table = tables.forTable(ID);
        for (var name : new String[]{ "DOC", "SECOND_DOC" }) {
            assertThat(table.columnWithName(name).typeName()).isEqualTo("JSONB");
            assertThat(table.columnWithName(name).jdbcType()).isEqualTo(Types.OTHER);
        }
        final var serializer = new JsonTableChangeSerializer();
        final var restored = serializer.deserialize(serializer.serialize(new TableChanges().create(table)), false)
                .iterator().next().getTable();
        assertThat(restored.columnWithName("DOC")).isEqualTo(table.columnWithName("DOC"));
        assertThat(converter(restored.columnWithName("DOC")).convert(HexFormat.of().parseHex(HEX))).isEqualTo("0x" + HEX);
    }

    @ParameterizedTest
    @ValueSource(ints = { Types.OTHER, Types.BLOB, Types.VARBINARY, Types.VARCHAR })
    void shouldUsePlainStringsForJsonbRegardlessOfDriverTypeCode(int jdbcType) {
        final var column = Column.editor().name("DOC").type("JSONB").jdbcType(jdbcType).optional(true).create();
        final var schema = converters.schemaBuilder(column).optional().build();
        assertThat(schema.type()).isEqualTo(Schema.Type.STRING);
        assertThat(schema.name()).isNull();
        final var converter = converters.converter(column, new Field("DOC", 0, schema));
        assertThat(converter.convert(HexFormat.of().parseHex(HEX))).isEqualTo("0x" + HEX);
        assertThat(converter.convert(new byte[0])).isEqualTo("0x");
        assertThat(converter.convert("{\"name\":\"1\"}")).isEqualTo("{\"name\":\"1\"}");
        assertThat(converter.convert("null")).isEqualTo("null");
        assertThat(converter.convert(null)).isNull();
        assertThat(converter.convert(new SqlExpression("HEXTORAW('" + HEX + "')"))).isEqualTo("0x" + HEX);
    }

    @Test
    void shouldRejectUnavailableJsonbExpressionsInsteadOfInventingAValue() {
        final var column = Column.editor().name("DOC").type("JSONB").jdbcType(Types.OTHER).optional(true).create();
        assertThatThrownBy(() -> converter(column).convert(new SqlExpression("OUT_BLOB"))).isInstanceOf(DataException.class);
    }

    @Test
    void shouldPassBinaryJsonbThroughInsertUpdateAndDeleteRedo() {
        final var tables = new Tables();
        new DamengDdlParser().parse("CREATE TABLE APP.T(ID INT PRIMARY KEY, DOC JSONB)", tables, "APP");
        final var table = tables.forTable(ID);
        final var convert = converter(table.columnWithName("DOC"));
        final var parser = new LogMinerDmlParser();
        final var insert = parser.parse("INSERT INTO APP.T(ID,DOC) VALUES(1,0x" + HEX + ")", table);
        assertThat(convert.convert(insert.newValues()[1])).isEqualTo("0x" + HEX);
        final var update = parser.parse("UPDATE APP.T SET DOC=NULL WHERE ID=1 AND DOC=0x" + HEX, table);
        assertThat(convert.convert(update.oldValues()[1])).isEqualTo("0x" + HEX);
        assertThat(convert.convert(update.newValues()[1])).isNull();
        final var delete = parser.parse("DELETE FROM APP.T WHERE ID=1 AND DOC=0x" + HEX, table);
        assertThat(convert.convert(delete.oldValues()[1])).isEqualTo("0x" + HEX);
    }

    private ValueConverter converter(Column column) {
        return converters.converter(column, new Field(column.name(), 0, converters.schemaBuilder(column).optional().build()));
    }
}
