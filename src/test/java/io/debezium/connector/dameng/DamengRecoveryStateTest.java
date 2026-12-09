/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.dameng;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.util.Set;

import org.junit.jupiter.api.Test;

import io.debezium.connector.dameng.logminer.LogMinerRow;

class DamengRecoveryStateTest {
    @Test
    void shouldRequireRealStartAndReevaluateTheNextUseOfTheSameXid() {
        final var state = state(300);
        assertThat(state.skip(row(101, 100, 1))).isFalse();
        assertThat(state.skip(row(99, 100, 6))).isFalse();
        assertThat(state.skip(row(100, 0, 6))).isTrue();
        assertThat(state.skip(row(120, 0, 1))).isTrue();
        assertThat(state.skip(row(130, 130, 6))).isFalse();
        assertThat(state.skip(row(155, 130, 1))).isFalse();
        assertThat(state.skip(row(160, 130, 7))).isFalse();
    }

    @Test
    void shouldKeepTheMatchedStartRecoverableUntilBothScanAndCandidatePassTheUpperBound() {
        final var state = state(300);
        assertThat(state.safeReplayLsn(90, 99)).isEqualTo(90);
        assertThat(state.skip(row(100, 0, 6))).isTrue();
        assertThat(state.skip(row(300, 100, 1))).isTrue();
        assertThat(state.safeReplayLsn(180, 300)).isEqualTo(100);
        assertThat(state.safeReplayLsn(300, 380)).isEqualTo(100);
        assertThat(state.safeReplayLsn(301, 299)).isEqualTo(100);
        assertThat(state.safeReplayLsn(301, 380)).isEqualTo(301);
        assertThat(state.safeReplayLsn(390, 400)).isEqualTo(390);

        final var afterSecondCrash = new DamengRecoveryState(new DamengRecoveryState.Generation(11, 3), 400, Set.of());
        assertThat(afterSecondCrash.skip(row(100, 0, 6))).isFalse();
        assertThat(afterSecondCrash.skip(row(120, 0, 1))).isFalse();
    }

    @Test
    void shouldFailOnContradictoryCommitOrRowsBeyondTheRecordedUpperBound() {
        final var state = state(300);
        state.skip(row(100, 0, 6));
        assertThatThrownBy(() -> state.skip(row(200, 100, 7))).hasMessageContaining("LSN 200").hasMessageContaining("100");
        assertThatThrownBy(() -> state.skip(row(301, 100, 1))).hasMessageContaining("LSN 301").hasMessageContaining("300");
        state.safeReplayLsn(310, 310);
        assertThatThrownBy(() -> state.skip(row(320, 100, 38))).hasMessageContaining("LSN 320");
    }

    @Test
    void shouldIgnoreAllEvidenceWhenTheUpperBoundIsUnusable() {
        assertThat(state(0).skip(row(100, 0, 6))).isFalse();
        assertThat(state(99).skip(row(100, 0, 6))).isFalse();
    }

    private static DamengRecoveryState state(long upper) {
        return new DamengRecoveryState(new DamengRecoveryState.Generation(11, 2), upper, Set.of(new DamengRecoveryState.Key(12075L, 100L)));
    }

    private static LogMinerRow row(long lsn, long startLsn, int op) {
        return new LogMinerRow(lsn, startLsn, 0, "0000000000002F2B", op, 0, null, null, null, null, "1", 0, 0, null);
    }
}
