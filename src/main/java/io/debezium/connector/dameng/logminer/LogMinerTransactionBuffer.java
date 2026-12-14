/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.connector.dameng.logminer;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.function.Predicate;
import java.util.stream.Stream;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import io.debezium.connector.dameng.DamengConnectorConfig.LogMiningBufferType;
import io.debezium.connector.dameng.logminer.events.EventType;

/**
 * Retains provisional transactions across mining windows. The default strategy reconstructs
 * carried transactions to see DM's final rollback flags. Incremental mining applies verified
 * rollback markers to provisional rows. Files are disposable, never restart state.
 */
public final class LogMinerTransactionBuffer implements AutoCloseable {
    private static final Logger LOGGER = LoggerFactory.getLogger(LogMinerTransactionBuffer.class);
    private final Map<String, Transaction> transactions = new LinkedHashMap<>();
    private final boolean incremental;
    private Predicate<LogMinerRow> recoveryFilter;
    // A committed lifetime can remain queued for dispatch when a later START reuses its XID.
    private final Set<Transaction> displacedCommits = new LinkedHashSet<>();
    private final long memoryLimit;
    private final long maxSqlBytes;
    private final long maxTransactions;
    private final LogMinerSpillStore store;
    // Buckets contain only nonempty resident transactions. The fixed control array
    // is separate from the per-transaction metadata estimate, as are store buffers.
    private final Transaction[] spillBuckets;
    private long nonemptySpillBuckets;
    private final long baselineLsn;
    private long memoryBytes;
    private long bufferedRecords;
    private long spilledTransactions;
    private long openTransactions;
    private long windowBytes;
    private long windowRecords;
    private IllegalStateException capacityFailure;
    private boolean initialWindow = true;
    private boolean reconstructionRequired;
    private LogMinerRow fragment;
    private int fragmentSequence;
    private StringBuilder sql;
    private RuntimeException inputFailure;
    private DispatchProgress dispatchProgress;

    public LogMinerTransactionBuffer(long memoryLimit, long maxSqlBytes, long maxTransactions, Path spillPath, long spillLimit) {
        this(memoryLimit, maxSqlBytes, maxTransactions, spillPath, spillLimit, 0);
    }

    public LogMinerTransactionBuffer(long memoryLimit, long maxSqlBytes, long maxTransactions, Path spillPath, long spillLimit,
                                     long baselineLsn) {
        this(memoryLimit, maxSqlBytes, maxTransactions, spillPath, spillLimit, baselineLsn, LogMiningBufferType.HYBRID);
    }

    public LogMinerTransactionBuffer(long memoryLimit, long maxSqlBytes, long maxTransactions, Path spillPath, long spillLimit,
                                     long baselineLsn, LogMiningBufferType bufferType) {
        this(memoryLimit, maxSqlBytes, maxTransactions, spillPath, spillLimit, baselineLsn, bufferType, false);
    }

    public LogMinerTransactionBuffer(long memoryLimit, long maxSqlBytes, long maxTransactions, Path spillPath, long spillLimit,
                                     long baselineLsn, LogMiningBufferType bufferType, boolean incremental) {
        this.incremental = incremental;
        if (memoryLimit <= 0 || maxSqlBytes <= 0 || maxTransactions <= 0 || spillLimit <= 0) {
            throw new IllegalArgumentException("Dameng transaction buffer limits must be positive");
        }
        this.memoryLimit = memoryLimit;
        this.maxSqlBytes = maxSqlBytes;
        this.maxTransactions = maxTransactions;
        this.baselineLsn = baselineLsn;
        store = Objects.requireNonNull(bufferType) == LogMiningBufferType.HYBRID ? new LogMinerSpillStore(spillPath, spillLimit) : null;
        spillBuckets = store == null ? null : new Transaction[Long.SIZE - 1];
    }

    /** Apply this Task's database recovery evidence to complete logical rows. */
    public void setRecoveryFilter(Predicate<LogMinerRow> filter) {
        recoveryFilter = filter;
    }

    public void beginWindow() {
        beginWindow(null);
    }

    public void beginWindow(DispatchProgress progress) {
        finishWindow();
        windowBytes = 0;
        windowRecords = 0;
        dispatchProgress = progress;
    }

    public void add(LogMinerRow row) {
        checkCapacityFailure();
        try {
            addRow(row);
        }
        catch (RuntimeException e) {
            inputFailure = e;
            throw e;
        }
    }

    private void addRow(LogMinerRow row) {
        if (row.continuation() < 0 || row.continuation() > 1 || row.rollback() < 0 || row.rollback() > 1) {
            throw new IllegalStateException("Invalid Dameng CSF=" + row.continuation() + " or ROLL_BACK=" + row.rollback() + " at " + row.position());
        }
        // Tested DM builds number pieces 0, 1, ...; a gap, duplicate or orphan
        // suffix must never be interpreted as a complete SQL statement.
        final long expectedSequence = fragment == null ? 0 : (long) fragmentSequence + 1;
        if (row.sequence() != expectedSequence) {
            throw new IllegalStateException("Invalid Dameng SQL continuation SSN, expected " + expectedSequence + " at " + row.position());
        }
        if ((fragment != null || row.continuation() == 1) && (row.redo() == null || row.redo().isEmpty()
                || row.recordSetId() == null || row.recordSetId().isBlank())) {
            throw new IllegalStateException("Missing Dameng SQL continuation SQL_REDO or RS_ID at " + row.position());
        }
        final long bytes = estimatedBytes(row) + (row.continuation() != 0 || fragment != null
                ? 128L + (row.redo() == null ? 0 : 6L * row.redo().length())
                : 0);
        // Cumulative input is telemetry, not resident memory. Rows can spill or be
        // discarded while an arbitrarily long mining session keeps making progress.
        windowBytes += bytes;
        windowRecords++;
        if (fragment != null) {
            if (fragment.lsn() != row.lsn() || fragment.operation() != row.operation()
                    || !Objects.equals(fragment.transactionId(), row.transactionId()) || !Objects.equals(fragment.recordSetId(), row.recordSetId())
                    || fragment.rollback() != row.rollback()
                    || (row.objectId() > 0 && fragment.objectId() != row.objectId())
                    || (row.objectVersion() >= 0 && fragment.objectVersion() >= 0 && fragment.objectVersion() != row.objectVersion())) {
                throw new IllegalStateException("Interleaved or missing Dameng SQL continuation at " + row.position());
            }
            checkSqlSize(row, sql.length());
            sql.append(row.redo());
            fragmentSequence = row.sequence();
            if (row.continuation() == 0) {
                accept(fragment.withRedo(sql.toString()));
                fragment = null;
                sql = null;
            }
        }
        else if (row.continuation() != 0) {
            checkSqlSize(row, 0);
            fragment = row;
            fragmentSequence = row.sequence();
            sql = new StringBuilder(row.redo());
        }
        else {
            checkSqlSize(row, 0);
            accept(row);
        }
    }

    private void checkSqlSize(LogMinerRow row, int assembledCharacters) {
        final long characters = (long) assembledCharacters + (row.redo() == null ? 0 : row.redo().length());
        // Check before builder growth and the final String copy. The limit counts
        // UTF-16 payload bytes; JDBC input and temporary copies need additional heap.
        if (characters > maxSqlBytes / 2 || characters > Integer.MAX_VALUE - 8L) {
            throw capacityFailure("Dameng SQL at LSN " + row.lsn() + " exceeds log.mining.buffer.max.sql.bytes=" + maxSqlBytes);
        }
    }

    private IllegalStateException capacityFailure(String message) {
        capacityFailure = new IllegalStateException(message + ". No partial window can be published or its replay LSN advanced; retain archives for restart");
        return capacityFailure;
    }

    private void checkCapacityFailure() {
        if (inputFailure != null) {
            throw inputFailure;
        }
        if (capacityFailure != null) {
            throw capacityFailure;
        }
    }

    private void accept(LogMinerRow row) {
        final var eventType = row.eventType();
        if (eventType == EventType.START) {
            final var previous = transactions.get(row.transactionId());
            if (previous != null) {
                if (previous.isOpen()) {
                    throw new IllegalStateException("Dameng START overlaps an unfinished transaction at " + row.position());
                }
                if (previous.isFullyRolledBack()) {
                    release(previous);
                }
                else {
                    transactions.remove(previous.id);
                    displacedCommits.add(previous);
                }
            }
        }
        final long recordSetId = incremental ? validateIncrementalRow(row) : -1;
        if (recoveryFilter != null && recoveryFilter.test(row)) {
            return;
        }
        if (eventType == EventType.SEQUENCE_MODIFY) {
            return;
        }
        if (row.transactionId() == null) {
            throw new IllegalStateException("Missing Dameng transaction id at LSN " + row.lsn());
        }
        Transaction tx = transactions.get(row.transactionId());
        if (tx == null) {
            if (baselineLsn > 0 && row.startLsn() == 0 && (eventType == EventType.COMMIT || eventType == EventType.XA_COMMIT ||
                    (eventType == EventType.ROLLBACK && row.rollback() == 1 && "-1".equals(row.recordSetId())))) {
                // A terminal marker without any post-baseline row has no captured
                // data to publish. Pre-baseline operations are outside this stream.
                return;
            }
            // A mid-transaction row without a remembered start cannot be safely committed.
            if (!initialWindow && baselineLsn == 0 && row.startLsn() == 0 && eventType != EventType.START) {
                throw new IllegalStateException("Missing cached Dameng transaction " + row.transactionId() + " at LSN " + row.lsn()
                        + "; retain archives and restart from a complete transaction boundary");
            }
            if ((long) transactions.size() + displacedCommits.size() >= maxTransactions) {
                throw capacityFailure("Dameng resident transaction count exceeds log.mining.buffer.max.transactions=" + maxTransactions);
            }
            // Include 32 estimated bytes for the two eviction links and bucket index.
            final long metadata = (incremental ? 304L : 288L) + 2L * row.transactionId().length();
            makeRoom(metadata);
            if (metadata > memoryLimit - memoryBytes) {
                throw capacityFailure("Dameng pending transaction metadata exceeds log.mining.buffer.memory.bytes=" + memoryLimit);
            }
            tx = new Transaction(row, metadata);
            transactions.put(tx.id, tx);
            memoryBytes += metadata;
            openTransactions++;
        }
        tx.validateStart(row);
        final boolean wasOpen = tx.isOpen();
        if (incremental && !wasOpen) {
            throw incrementalFailure(row, "row follows a terminal transaction marker");
        }
        if (!incremental && tx.carried
                && (eventType == EventType.COMMIT || eventType == EventType.XA_COMMIT || eventType == EventType.ROLLBACK || row.rollback() != 0)) {
            reconstructionRequired = true;
        }
        tx.startLsn = Math.min(tx.startLsn, row.startLsn() > 0 ? row.startLsn() : row.lsn());
        tx.startLsn = Math.max(tx.startLsn, baselineLsn);
        switch (eventType) {
            case COMMIT, XA_COMMIT -> {
                tx.commitLsn = row.lsn();
            }
            case ROLLBACK -> {
                // Tested DM versions identify terminal full rollback with operation
                // 36, ROLL_BACK=1 and RS_ID=-1, even when the mined range omits START.
                // Other rollback markers do not establish transaction completion.
                if (incremental && recordSetId < tx.maxDdlRecordSetId) {
                    throw incrementalFailure(row, "rollback of a transaction containing DDL");
                }
                tx.fullRollbackMarker = row.rollback() == 1 && "-1".equals(row.recordSetId());
                if (incremental && tx.fullRollbackMarker) {
                    // Keep the terminal identity for contradiction/reuse checks, but free the quota immediately.
                    releasePayload(tx);
                }
                else if (incremental && recordSetId < tx.maxRecordSetId) {
                    undo(tx, new RollbackBoundary(row.lsn(), recordSetId));
                }
            }
            case START -> {
                // The start position is recorded above. START is not a data row,
                // and its rollback flag does not establish transaction completion.
            }
            case PRE_COMMIT -> {
                // PRE_COMMIT alone does not complete a transaction.
            }
            default -> {
                if (incremental || row.rollback() == 0) {
                    if (incremental) {
                        if (eventType == EventType.DDL) {
                            final long ddlRecordSetId = parseRecordSetId(row.recordSetId());
                            // An unnumbered DDL is safe to commit, but cannot be ruled out of a rollback.
                            tx.maxDdlRecordSetId = Math.max(tx.maxDdlRecordSetId, ddlRecordSetId < 0 ? Long.MAX_VALUE : ddlRecordSetId);
                        }
                        tx.maxRecordSetId = Math.max(tx.maxRecordSetId, recordSetId);
                    }
                    final long bytes = estimatedBytes(row);
                    if (tx.file == null) {
                        makeRoom(bytes);
                        if (tx.file == null && bytes > memoryLimit - memoryBytes) {
                            spill(tx);
                        }
                    }
                    if (tx.file == null) {
                        tx.rows.add(row);
                        tx.memoryBytes += bytes;
                        memoryBytes += bytes;
                        updateSpillCandidate(tx);
                    }
                    else {
                        append(tx, row);
                    }
                    tx.recordCount++;
                    bufferedRecords++;
                }
            }
        }
        // Completion can change in either direction with a later nonterminal
        // rollback marker. Event-name increments are insufficient.
        if (wasOpen != tx.isOpen()) {
            openTransactions += wasOpen ? -1 : 1;
        }
        if ((eventType == EventType.COMMIT || eventType == EventType.XA_COMMIT) && dispatchProgress != null
                && dispatchProgress.canDiscard(tx.commitLsn, tx.id)) {
            release(tx);
        }
    }

    private static long validateIncrementalRow(LogMinerRow row) {
        return switch (row.eventType()) {
            case INSERT, UPDATE, DELETE -> recordSetId(row);
            case ROLLBACK -> {
                if (row.rollback() == 1 && "-1".equals(row.recordSetId())) {
                    yield -1;
                }
                yield recordSetId(row);
            }
            case START -> -1;
            case COMMIT, DDL, SEQUENCE_MODIFY -> {
                if (row.rollback() != 0) {
                    throw incrementalFailure(row, "unverified rollback flag");
                }
                yield -1;
            }
            default -> throw incrementalFailure(row, "unverified transaction operation");
        };
    }

    private static IllegalStateException incrementalFailure(LogMinerRow row, String reason) {
        return new IllegalStateException("Cannot apply Dameng incremental mining (" + reason + "), operation=" + row.operation()
                + ", ROLL_BACK=" + row.rollback() + " at " + row.position() + ". Use reread from the retained offset");
    }

    // DM emits decimal record sequence numbers. Accept signed int32 and unsigned uint32
    // encodings, reserving the literal -1 for the terminal rollback triple.
    static long recordSetId(LogMinerRow row) {
        final long id = parseRecordSetId(row.recordSetId());
        if (id < 0) {
            throw incrementalFailure(row, "invalid RS_ID");
        }
        return id;
    }

    private static long parseRecordSetId(String id) {
        if (id != null && !id.isEmpty() && id.length() <= 11) {
            final boolean negative = id.charAt(0) == '-';
            final int start = negative ? 1 : 0;
            long value = 0;
            for (int i = start; i < id.length(); i++) {
                final int digit = id.charAt(i) - '0';
                if (digit < 0 || digit > 9) {
                    return -1;
                }
                value = 10 * value + digit;
            }
            if (id.length() > start && (negative ? value > 1 && value <= 0x8000_0000L : value <= 0xffff_ffffL)) {
                return negative ? 0x1_0000_0000L - value : value;
            }
        }
        return -1;
    }

    record RollbackBoundary(long lsn, long recordSetId) {
        boolean undoes(LogMinerRow row, long id) {
            return row.lsn() < lsn && id > recordSetId;
        }
    }

    private void undo(Transaction tx, RollbackBoundary boundary) {
        final long previousCount = tx.recordCount;
        if (tx.file != null) {
            final var survivors = store.undo(tx.file, tx.diskBytes, tx.recordCount, tx.maxFrameBytes, boundary);
            if (survivors == null) {
                return;
            }
            tx.file = survivors.file();
            tx.diskBytes = survivors.bytes();
            tx.recordCount = survivors.rows();
            tx.maxFrameBytes = survivors.maxFrameBytes();
            tx.maxRecordSetId = survivors.maxRecordSetId();
        }
        else {
            int kept = 0;
            long maxId = -1;
            for (var row : tx.rows) {
                final long id = recordSetId(row);
                if (boundary.undoes(row, id)) {
                    final long bytes = estimatedBytes(row);
                    tx.memoryBytes -= bytes;
                    memoryBytes -= bytes;
                }
                else {
                    tx.rows.set(kept++, row);
                    maxId = Math.max(maxId, id);
                }
            }
            if (kept == tx.rows.size()) {
                return;
            }
            tx.rows.subList(kept, tx.rows.size()).clear();
            tx.rows.trimToSize();
            tx.recordCount = kept;
            tx.maxRecordSetId = maxId;
            updateSpillCandidate(tx);
        }
        bufferedRecords -= previousCount - tx.recordCount;
    }

    public boolean requiresReconstruction() {
        return reconstructionRequired;
    }

    /** Discard provisional images before rebuilding the entire safe replay range. */
    public void resetForReconstruction() {
        finishWindow();
        for (var tx : retainedTransactions().toList()) {
            release(tx);
        }
        initialWindow = true;
        reconstructionRequired = false;
        dispatchProgress = null;
    }

    private void requireValidatedHistory() {
        finishWindow();
        if (reconstructionRequired) {
            throw new IllegalStateException("Dameng cross-window transaction history must be reconstructed before delivery or replay advancement");
        }
    }

    private void makeRoom(long bytes) {
        if (store == null) {
            if (bytes > memoryLimit - memoryBytes) {
                throw capacityFailure("Dameng transaction buffer exceeds log.mining.buffer.memory.bytes=" + memoryLimit
                        + " with log.mining.buffer.type=memory; increase the memory budget, reduce the mining window or use hybrid buffering");
            }
            return;
        }
        while (bytes > memoryLimit - memoryBytes) {
            if (nonemptySpillBuckets == 0) {
                break;
            }
            // All members of the largest occupied power-of-two bucket are within
            // a factor of two of the largest resident transaction. No map scan.
            spill(spillBuckets[Long.SIZE - 1 - Long.numberOfLeadingZeros(nonemptySpillBuckets)]);
        }
    }

    private void updateSpillCandidate(Transaction tx) {
        if (spillBuckets == null) {
            return;
        }
        final int bucket = Long.SIZE - 1 - Long.numberOfLeadingZeros(tx.memoryBytes);
        if (bucket == tx.spillBucket) {
            return;
        }
        removeSpillCandidate(tx);
        if (bucket < 0) {
            return; // An undo emptied the resident transaction.
        }
        tx.spillBucket = bucket;
        tx.nextSpill = spillBuckets[bucket];
        if (tx.nextSpill != null) {
            tx.nextSpill.previousSpill = tx;
        }
        spillBuckets[bucket] = tx;
        nonemptySpillBuckets |= 1L << bucket;
    }

    private void removeSpillCandidate(Transaction tx) {
        final int bucket = tx.spillBucket;
        if (bucket < 0) {
            return;
        }
        if (tx.previousSpill == null) {
            spillBuckets[bucket] = tx.nextSpill;
        }
        else {
            tx.previousSpill.nextSpill = tx.nextSpill;
        }
        if (tx.nextSpill != null) {
            tx.nextSpill.previousSpill = tx.previousSpill;
        }
        if (spillBuckets[bucket] == null) {
            nonemptySpillBuckets &= ~(1L << bucket);
        }
        tx.previousSpill = null;
        tx.nextSpill = null;
        tx.spillBucket = -1;
    }

    private void spill(Transaction tx) {
        tx.file = store.create();
        for (var row : tx.rows) {
            append(tx, row);
        }
        removeSpillCandidate(tx);
        memoryBytes -= tx.memoryBytes;
        tx.memoryBytes = 0;
        tx.rows.clear();
        // Release the ArrayList backing storage as well as its row references.
        tx.rows = new ArrayList<>();
        spilledTransactions++;
        LOGGER.info("Dameng transaction {} at start LSN {} spilled to {} (memory threshold={} bytes, buffered records={})",
                tx.id, tx.startLsn, tx.file, memoryLimit, tx.recordCount);
    }

    private void append(Transaction tx, LogMinerRow row) {
        final long bytes = store.append(tx.file, row);
        tx.diskBytes += bytes;
        tx.maxFrameBytes = Math.max(tx.maxFrameBytes, bytes);
    }

    public void finishWindow() {
        checkCapacityFailure();
        if (fragment != null) {
            throw new IllegalStateException("Incomplete Dameng SQL continuation at LSN " + fragment.lsn());
        }
        if (store != null) {
            store.flush();
        }
    }

    private Stream<Transaction> retainedTransactions() {
        final var current = transactions.values().stream();
        return displacedCommits.isEmpty() ? current : Stream.concat(current, displacedCommits.stream());
    }

    public List<Transaction> committedTransactions() {
        requireValidatedHistory();
        final var committed = retainedTransactions().filter(tx -> tx.commitLsn > 0)
                .sorted(Comparator.comparingLong(Transaction::commitLsn).thenComparing(Transaction::id)).toList();
        if (!displacedCommits.isEmpty()) {
            for (int i = 1; i < committed.size(); i++) {
                final var previous = committed.get(i - 1);
                final var next = committed.get(i);
                if (previous.commitLsn == next.commitLsn && previous.id.equals(next.id)) {
                    throw new IllegalStateException("Duplicate Dameng commit position for XID=" + next.id + " at LSN " + next.commitLsn);
                }
            }
        }
        return committed;
    }

    private void releasePayload(Transaction tx) {
        if (tx.file != null) {
            store.delete(tx.file, tx.diskBytes);
            tx.file = null;
            tx.diskBytes = 0;
        }
        removeSpillCandidate(tx);
        memoryBytes -= tx.memoryBytes;
        bufferedRecords -= tx.recordCount;
        tx.rows = null;
        tx.memoryBytes = 0;
        tx.recordCount = 0;
        tx.maxFrameBytes = 0;
        tx.maxRecordSetId = -1;
    }

    public void release(Transaction tx) {
        releasePayload(tx);
        if (tx.isOpen()) {
            openTransactions--;
        }
        memoryBytes -= tx.metadataBytes;
        if (!transactions.remove(tx.id, tx)) {
            displacedCommits.remove(tx);
        }
    }

    public long completeWindow(long end) {
        requireValidatedHistory();
        for (var tx : transactions.values().stream().filter(Transaction::isFullyRolledBack).toList()) {
            release(tx);
        }
        transactions.values().forEach(tx -> tx.carried = true);
        initialWindow = false;
        dispatchProgress = null;
        return retainedTransactions().mapToLong(tx -> tx.startLsn).min().orElse(end);
    }

    public long memoryBytes() {
        return memoryBytes;
    }

    public long diskBytes() {
        return store == null ? 0 : store.bytes();
    }

    public long bufferedRecords() {
        return bufferedRecords;
    }

    public long spilledTransactions() {
        return spilledTransactions;
    }

    public long openTransactions() {
        return openTransactions;
    }

    public List<OpenTransactionDetails> openTransactionDetails() {
        return transactions.values().stream().filter(Transaction::isOpen)
                .map(tx -> new OpenTransactionDetails(tx.id, tx.startLsn, tx.recordCount)).toList();
    }

    public Optional<OpenTransactionDetails> openTransactionAt(long lsn) {
        return transactions.values().stream().filter(tx -> tx.startLsn == lsn && tx.isOpen()).findFirst()
                .map(tx -> new OpenTransactionDetails(tx.id, tx.startLsn, tx.recordCount));
    }

    public long windowBytes() {
        return windowBytes;
    }

    public long windowRecords() {
        return windowRecords;
    }

    public boolean isCapacityExceeded() {
        return capacityFailure != null;
    }

    public static boolean isStorageFailure(Throwable failure) {
        return failure instanceof LogMinerSpillStore.StorageException;
    }

    private static long estimatedBytes(LogMinerRow row) {
        return 384L + stringBytes(row.transactionId()) + stringBytes(row.owner()) + stringBytes(row.tableName()) + stringBytes(row.username())
                + stringBytes(row.redo()) + stringBytes(row.recordSetId());
    }

    private static long stringBytes(String value) {
        return value == null ? 0 : 40L + 2L * value.length();
    }

    @Override
    public void close() {
        try {
            if (store != null) {
                store.close();
            }
        }
        finally {
            recoveryFilter = null;
            transactions.clear();
            displacedCommits.clear();
            if (spillBuckets != null) {
                java.util.Arrays.fill(spillBuckets, null);
            }
            nonemptySpillBuckets = 0;
            openTransactions = 0;
            memoryBytes = 0;
            bufferedRecords = 0;
            fragment = null;
            sql = null;
            dispatchProgress = null;
        }
    }

    /**
     * Fixed delivery frontier for a mining read. Keep the checkpoint transaction
     * for the dispatcher's row resume and transaction metadata completion hooks.
     */
    public record DispatchProgress(long commitLsn, String transactionId) {
        public boolean canDiscard(long candidateCommitLsn, String candidateId) {
            if (candidateCommitLsn != commitLsn) {
                return candidateCommitLsn < commitLsn;
            }
            // A snapshot frontier covers every transaction through its LSN.
            return transactionId == null || candidateId.compareTo(transactionId) < 0;
        }
    }

    /**
     * Metadata for diagnostics, including open transactions with no buffered rows.
     * The start LSN is the retained replay position and may be bounded by the transaction baseline.
     */
    public record OpenTransactionDetails(String id, long startLsn, long recordCount) {
    }

    public final class Transaction {
        private final String id;
        private final long metadataBytes;
        // startLsn is a replay floor and may be clamped to the snapshot baseline.
        private final long firstSeenLsn;
        private long knownStartLsn;
        private long startLsn;
        private long commitLsn;
        private boolean fullRollbackMarker;
        private boolean carried;
        private long maxDdlRecordSetId = -1;
        private long maxRecordSetId = -1;
        private ArrayList<LogMinerRow> rows = new ArrayList<>();
        private Path file;
        private long memoryBytes;
        private long diskBytes;
        private long recordCount;
        private long maxFrameBytes;
        private Transaction previousSpill;
        private Transaction nextSpill;
        private int spillBucket = -1;

        private Transaction(LogMinerRow row, long metadataBytes) {
            id = row.transactionId();
            startLsn = row.startLsn() > 0 ? row.startLsn() : row.lsn();
            firstSeenLsn = row.lsn();
            knownStartLsn = row.eventType() == EventType.START ? row.lsn() : 0;
            this.metadataBytes = metadataBytes;
        }

        private void validateStart(LogMinerRow row) {
            final long start = row.startLsn();
            if (start <= 0) {
                return;
            }
            if ((knownStartLsn > 0 && start != knownStartLsn) || start > firstSeenLsn) {
                throw new IllegalStateException("Conflicting Dameng START_SCN=" + start + " at " + row.position()
                        + "; cannot associate the row with the buffered transaction");
            }
            knownStartLsn = start;
        }

        public String id() {
            return id;
        }

        private boolean isFullyRolledBack() {
            // Full rollback discards all buffered data, including provisional rows.
            return commitLsn == 0 && fullRollbackMarker;
        }

        private boolean isOpen() {
            return commitLsn == 0 && !isFullyRolledBack();
        }

        public long commitLsn() {
            return commitLsn;
        }

        public Cursor open() {
            return new Cursor(this);
        }

        private LogMinerSpillStore.Reader openFile() {
            return store.read(file, diskBytes, recordCount, maxFrameBytes);
        }
    }

    /** One row at a time even for a transaction much larger than the heap. */
    public static final class Cursor implements AutoCloseable {
        private final Transaction tx;
        private final LogMinerSpillStore.Reader reader;
        private int index;

        private Cursor(Transaction tx) {
            this.tx = tx;
            reader = tx.file == null ? null : tx.openFile();
        }

        public LogMinerRow next() {
            return reader == null ? (index < tx.rows.size() ? tx.rows.get(index++) : null) : reader.next();
        }

        @Override
        public void close() {
            if (reader != null) {
                reader.close();
            }
        }
    }
}
