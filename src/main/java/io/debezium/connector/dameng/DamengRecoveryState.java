/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.dameng;

import java.sql.SQLException;
import java.time.Duration;
import java.util.HashMap;
import java.util.Map;
import java.util.Set;

import org.apache.kafka.connect.errors.ConnectException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import io.debezium.connector.dameng.logminer.LogMinerRow;
import io.debezium.connector.dameng.logminer.events.EventType;

/** Task-local positive evidence from a single startup of the writable source. Never serialized into offsets. */
final class DamengRecoveryState {
    private static final Logger LOGGER = LoggerFactory.getLogger(DamengRecoveryState.class);
    // Covers the sampled key and its potential entry in the active-XID index, including map overhead.
    static final int BYTES_PER_KEY = 384;

    record Generation(long databaseMagic, long startupCount) {
        void validateUnchanged(Generation current) throws SQLException {
            if (databaseMagic != current.databaseMagic || current.startupCount < startupCount) {
                throw new ConnectException("Discontinuous Dameng DB_MAGIC/STARTUP_COUNT: expected " + this + ", observed " + current);
            }
            if (current.startupCount > startupCount) {
                throw new SQLException("Dameng restarted during mining: STARTUP_COUNT " + startupCount + " -> " + current.startupCount
                        + "; reconnect and replay from the persisted LSN", "08006");
            }
        }
    }

    record Key(long xid, long beginLsn) {
    }

    private final Generation generation;
    private final long upperLsn;
    private final long reservedBytes;
    private Set<Key> keys;
    private final Map<Long, Long> activeStarts = new HashMap<>();
    private Key oldestMatch;
    private int matches;
    private long lastDiagnostic;

    DamengRecoveryState(Generation generation, long upperLsn, Set<Key> keys) {
        this.generation = generation;
        this.upperLsn = upperLsn;
        if (upperLsn <= 0 || keys.stream().anyMatch(key -> key.beginLsn() > upperLsn)) {
            LOGGER.warn("Ignoring Dameng startup rollback evidence: CUR_LSN={} does not bound the sampled keys", upperLsn);
            this.keys = Set.of();
        }
        else {
            this.keys = Set.copyOf(keys);
        }
        reservedBytes = (long) this.keys.size() * BYTES_PER_KEY;
    }

    Generation generation() {
        return generation;
    }

    long reservedBytes() {
        return reservedBytes;
    }

    boolean skip(LogMinerRow row) {
        if ((keys.isEmpty() && activeStarts.isEmpty()) || row.transactionId() == null) {
            return false;
        }
        // LogMiner renders RAW XIDs as unsigned hexadecimal, while V$RECV_ROLLBACK_TRX exposes BIGINT.
        final long xid;
        try {
            xid = Long.parseUnsignedLong(row.transactionId(), 16);
        }
        catch (NumberFormatException e) {
            return false;
        }
        final var event = row.eventType();
        if (event == EventType.START) {
            final var key = new Key(xid, row.lsn());
            if (!keys.contains(key)) {
                activeStarts.remove(xid);
                return false;
            }
            activeStarts.put(xid, row.lsn());
            matches++;
            if (oldestMatch == null || oldestMatch.beginLsn() > row.lsn()) {
                oldestMatch = key;
            }
        }
        final var start = activeStarts.get(xid);
        if (start == null) {
            return false;
        }
        if (row.lsn() > upperLsn || row.commitLsn() > 0 || (row.startLsn() > 0 && row.startLsn() != start)
                || (event != EventType.START && event != EventType.INSERT && event != EventType.DELETE && event != EventType.UPDATE
                        && event != EventType.ROLLBACK)) {
            throw new ConnectException("Contradictory or unsupported redo for Dameng startup rollback at " + row.position()
                    + ", OPERATION_CODE=" + row.operation() + ", matched BEGIN_LSN=" + start + ", recovery CUR_LSN=" + upperLsn);
        }
        return true;
    }

    /** Derive from the ordinary buffer's fresh candidate independently of the previous protected offset. */
    long safeReplayLsn(long candidate, long scannedThrough) {
        if (scannedThrough >= upperLsn) {
            // No later START can match this sample. Retain only active XIDs to detect contradictory redo or reuse.
            keys = Set.of();
        }
        if (oldestMatch == null) {
            return candidate;
        }
        if (candidate > upperLsn && scannedThrough >= upperLsn) {
            oldestMatch = null;
            return candidate;
        }
        final long now = System.nanoTime();
        if (lastDiagnostic == 0 || now - lastDiagnostic >= Duration.ofMinutes(1).toNanos()) {
            LOGGER.info("Dameng startup rollback protection: startupCount={}, matches={}, oldestXid={}, oldestStartLsn={}, upperLsn={}, candidate={}",
                    generation.startupCount(), matches, oldestMatch.xid(), oldestMatch.beginLsn(), upperLsn, candidate);
            lastDiagnostic = now;
        }
        return Math.min(candidate, oldestMatch.beginLsn());
    }
}
