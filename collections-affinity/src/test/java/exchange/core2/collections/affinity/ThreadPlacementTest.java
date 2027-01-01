package exchange.core2.collections.affinity;

import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.BitSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.atomic.AtomicReference;

import static exchange.core2.collections.affinity.CpuSetsTest.bits;
import static exchange.core2.collections.affinity.ThreadPlacement.*;
import static org.junit.Assert.*;
import static org.junit.Assume.assumeTrue;

public class ThreadPlacementTest {

    @Rule
    public TemporaryFolder tmp = new TemporaryFolder();

    private static final Set<Check> ALL_CHECKS = Set.of(Check.DISTINCT_PHYSICAL_CORES, Check.COMMON_LAST_LEVEL_CACHE);
    private static final BitSet CACHE_A = bits(0, 1, 2, 3);
    private static final BitSet CACHE_B = bits(4, 5, 6, 7);

    private Snapshot snapshot(String role, int wanted, int cpu, BitSet core, BitSet cache) {
        return new Snapshot(role, wanted, bits(cpu), core, cache, 0);
    }

    private Result check(Snapshot... snapshots) {
        return validate(List.of(snapshots), ALL_CHECKS, Set.of());
    }

    @Test
    public void validSameCacheDistinctCores() {
        assertEquals(Status.CONFIRMED, check(snapshot("producer", 0, 0, bits(0, 1), CACHE_A),
                snapshot("consumer", 2, 2, bits(2, 3), CACHE_A)).status());
    }

    @Test
    public void wrongCpuAndUnpinnedAreMismatches() {
        assertEquals(Status.MISMATCH, check(snapshot("worker", 0, 2, bits(2, 3), CACHE_A)).status());
        assertEquals(Status.MISMATCH, check(new Snapshot("worker", -1, bits(0, 1),
                new BitSet(), new BitSet(), -1)).status());
    }

    @Test
    public void intentionalSmtPairsStillNeedDistinctLogicalCpus() {
        final Snapshot a = snapshot("producer", 0, 0, bits(0, 1), CACHE_A);
        final Snapshot b = snapshot("consumer", 1, 1, bits(0, 1), CACHE_A);
        assertEquals(Status.MISMATCH, check(a, b).status());
        final Set<SmtPair> allowed = Set.of(new SmtPair("consumer", "producer"));
        assertEquals(Status.CONFIRMED, validate(List.of(a, b), ALL_CHECKS, allowed).status());
        assertEquals(Status.MISMATCH, validate(List.of(a, snapshot("consumer", 0, 0, bits(0, 1), CACHE_A)),
                ALL_CHECKS, allowed).status());
        assertThrows(IllegalArgumentException.class,
                () -> validate(List.of(a, b), ALL_CHECKS, Set.of(new SmtPair("producer", "typo"))));
    }

    @Test
    public void twoCachesOnOneNodeMismatch() {
        final Result r = check(snapshot("producer", 0, 0, bits(0, 1), CACHE_A),
                snapshot("consumer", 4, 4, bits(4, 5), CACHE_B));
        assertEquals(Status.MISMATCH, r.status());
        assertTrue(r.toString().contains("different last-level caches"));
        assertTrue(r.findings().get(0).roles().contains("producer"));
    }

    @Test
    public void unknownTopologyDoesNotConfirmAndMismatchWins() {
        final Snapshot a = snapshot("producer", 0, 0, bits(0, 1), CACHE_A);
        final Snapshot b = snapshot("consumer", 1, 1, new BitSet(), new BitSet());
        assertEquals(Status.MISMATCH, check(a, b).status());
        assertEquals(Status.MISMATCH, check(a, snapshot("consumer", 2, 1, new BitSet(), new BitSet())).status());
        assertEquals(Status.UNAVAILABLE, check(new Snapshot("worker", 0, new BitSet(),
                new BitSet(), new BitSet(), -1)).status());
        assertEquals(Status.UNAVAILABLE, check().status());
        assertEquals(Status.CONFIRMED, validate(List.of(a, b), Set.of(), Set.of()).status());
    }

    @Test
    public void noChecksStillRejectDuplicateLogicalCpu() {
        final Snapshot a = snapshot("producer", 0, 0, bits(0, 1), CACHE_A);
        final Snapshot b = snapshot("consumer", 0, 0, new BitSet(), new BitSet());
        final Result r = validate(List.of(a, b), Set.of(), Set.of());
        assertEquals(Status.MISMATCH, r.status());
        assertEquals("same logical CPU", r.findings().getFirst().reason());
        assertEquals(Status.MISMATCH, validate(List.of(b, a), Set.of(),
                Set.of(new SmtPair("producer", "consumer"))).status());
    }

    @Test
    public void oneKnownCoreProvesSharedOrDifferentInEitherOrder() {
        final Snapshot a = snapshot("producer", 0, 0, bits(0, 1), CACHE_A);
        final Snapshot shared = snapshot("consumer", 1, 1, new BitSet(), new BitSet());
        final Snapshot different = snapshot("consumer", 2, 2, new BitSet(), new BitSet());
        for (List<Snapshot> workers : List.of(List.of(a, shared), List.of(shared, a))) {
            final Result r = validate(workers, Set.of(Check.DISTINCT_PHYSICAL_CORES), Set.of());
            assertEquals(Status.MISMATCH, r.status());
            assertEquals("shared physical core", r.findings().getFirst().reason());
            assertEquals(Status.CONFIRMED, validate(workers, Set.of(Check.DISTINCT_PHYSICAL_CORES),
                    Set.of(new SmtPair("producer", "consumer"))).status());
        }
        for (List<Snapshot> workers : List.of(List.of(a, different), List.of(different, a))) {
            assertEquals(Status.CONFIRMED, validate(workers, Set.of(Check.DISTINCT_PHYSICAL_CORES), Set.of()).status());
        }
    }

    @Test
    public void oneKnownCacheProvesSameOrDifferentInEitherOrder() {
        final Snapshot a = snapshot("producer", 0, 0, bits(0, 1), CACHE_A);
        final Snapshot shared = snapshot("consumer", 2, 2, new BitSet(), new BitSet());
        final Snapshot different = snapshot("consumer", 4, 4, new BitSet(), new BitSet());
        for (List<Snapshot> workers : List.of(List.of(a, shared), List.of(shared, a))) {
            assertEquals(Status.CONFIRMED, validate(workers, Set.of(Check.COMMON_LAST_LEVEL_CACHE), Set.of()).status());
        }
        for (List<Snapshot> workers : List.of(List.of(a, different), List.of(different, a))) {
            final Result r = validate(workers, Set.of(Check.COMMON_LAST_LEVEL_CACHE), Set.of());
            assertEquals(Status.MISMATCH, r.status());
            assertEquals("different last-level caches", r.findings().getFirst().reason());
        }
    }

    @Test
    public void bothUnknownTopologyUnavailableForSelectedChecks() {
        final Snapshot a = snapshot("producer", 0, 0, new BitSet(), new BitSet());
        final Snapshot b = snapshot("consumer", 2, 2, new BitSet(), new BitSet());
        final Result core = validate(List.of(a, b), Set.of(Check.DISTINCT_PHYSICAL_CORES), Set.of());
        assertEquals(Status.UNAVAILABLE, core.status());
        assertEquals("physical core topology unknown", core.findings().getFirst().reason());
        final Result cache = validate(List.of(a, b), Set.of(Check.COMMON_LAST_LEVEL_CACHE), Set.of());
        assertEquals(Status.UNAVAILABLE, cache.status());
        assertEquals("last-level cache topology unknown", cache.findings().getFirst().reason());
        assertEquals(Status.CONFIRMED, validate(List.of(a, b), Set.of(), Set.of()).status());
        final Snapshot wrong = snapshot("consumer", 1, 2, new BitSet(), new BitSet());
        assertEquals(Status.MISMATCH, check(a, wrong).status());
    }

    @Test
    public void inconsistentKnownTopologiesDoNotConfirm() {
        final Snapshot a = snapshot("producer", 0, 0, bits(0, 1), CACHE_A);
        final Snapshot b = snapshot("consumer", 2, 2, bits(1, 2), bits(0, 1, 2));
        for (List<Snapshot> workers : List.of(List.of(a, b), List.of(b, a))) {
            final Result core = validate(workers, Set.of(Check.DISTINCT_PHYSICAL_CORES), Set.of());
            assertEquals(Status.MISMATCH, core.status());
            final Result cache = validate(workers, Set.of(Check.COMMON_LAST_LEVEL_CACHE), Set.of());
            assertEquals(Status.MISMATCH, cache.status());
        }
    }

    @Test
    public void snapshotCopiesSetsAndRejectsContradictoryTopology() {
        final BitSet mask = bits(2);
        final Snapshot s = new Snapshot("worker", 2, mask, bits(2, 3), CACHE_A, 0);
        mask.clear();
        s.effectiveMask().clear();
        s.physicalCore().clear();
        s.lastLevelCache().clear();
        assertEquals(bits(2), s.effectiveMask());
        assertEquals(bits(2, 3), s.physicalCore());
        assertEquals(CACHE_A, s.lastLevelCache());
        assertThrows(IllegalArgumentException.class, () -> snapshot("worker", 0, 0, bits(2, 3), CACHE_A));
        assertThrows(IllegalArgumentException.class, () -> snapshot("worker", 0, 0, bits(0, 1), CACHE_B));
        assertThrows(IllegalArgumentException.class, () -> check(s, s));
    }

    @Test
    public void readsObservedMaskAndStrictTopology() throws IOException {
        final Path root = tmp.getRoot().toPath(), status = root.resolve("status"), sysfs = root.resolve("cpu");
        Files.writeString(status, "Name:\tworker\nCpus_allowed_list:\t3\n");
        final Path cpu = sysfs.resolve("cpu3");
        write(cpu.resolve("topology/thread_siblings_list"), "1,3");
        write(cpu.resolve("cache/index0/level"), "1");
        write(cpu.resolve("cache/index0/shared_cpu_list"), "1,3");
        write(cpu.resolve("cache/index3/level"), "3");
        write(cpu.resolve("cache/index3/shared_cpu_list"), "0-3");
        Files.createDirectories(cpu.resolve("node7"));
        final Snapshot s = ThreadPlacement.read("worker", 1, status, sysfs);
        assertEquals(bits(3), s.effectiveMask());
        assertEquals(bits(1, 3), s.physicalCore());
        assertEquals(bits(0, 1, 2, 3), s.lastLevelCache());
        assertEquals(7, s.numaNode());
        assertEquals(Status.MISMATCH, check(s).status());
        Files.delete(cpu.resolve("cache/index3/shared_cpu_list"));
        assertTrue(ThreadPlacement.read("worker", 3, status, sysfs).lastLevelCache().isEmpty());
        Files.delete(cpu.resolve("topology/thread_siblings_list"));
        assertTrue(ThreadPlacement.read("worker", 3, status, sysfs).physicalCore().isEmpty());
        assertEquals(-1, ThreadPlacement.read("unreadable", 3, root.resolve("missing"), sysfs).numaNode());
    }

    @Test
    public void virtualThreadDoesNotPretendToBePinned() throws InterruptedException {
        final AtomicReference<Snapshot> observed = new AtomicReference<>();
        final Thread t = Thread.ofVirtual().start(() -> observed.set(capture(0)));
        t.join();
        assertFalse(observed.get().role().isBlank());
        assertTrue(observed.get().effectiveMask().isEmpty());
        assertEquals(Status.UNAVAILABLE, check(observed.get()).status());
    }

    @Test
    public void readsTheCallingPlatformThreadMask() throws IOException {
        final Path status = Path.of("/proc/thread-self/status");
        assumeTrue(System.getProperty("os.name", "").startsWith("Linux") && Files.isReadable(status));
        final String expected = Files.readAllLines(status).stream()
                .filter(line -> line.startsWith("Cpus_allowed_list:")).findFirst().orElseThrow().split(":", 2)[1];
        final Snapshot snapshot = capture("current", -1);
        assertEquals(CpuSets.parseList(expected), snapshot.effectiveMask());
    }

    private static void write(Path path, String value) throws IOException {
        Files.createDirectories(path.getParent());
        Files.writeString(path, value);
    }
}
