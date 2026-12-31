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

    private static final BitSet CACHE_A = bits(0, 1, 2, 3);
    private static final BitSet CACHE_B = bits(4, 5, 6, 7);

    private Snapshot snapshot(String role, int wanted, int cpu, BitSet core, BitSet cache) {
        return new Snapshot(role, wanted, bits(cpu), core, cache, 0);
    }

    private Result check(Snapshot... snapshots) {
        return validate(List.of(snapshots), true, true, Set.of());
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
        assertEquals(Status.CONFIRMED, validate(List.of(a, b), true, true, allowed).status());
        assertEquals(Status.MISMATCH, validate(List.of(a, snapshot("consumer", 0, 0, bits(0, 1), CACHE_A)),
                true, true, allowed).status());
        assertThrows(IllegalArgumentException.class,
                () -> validate(List.of(a, b), true, true, Set.of(new SmtPair("producer", "typo"))));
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
        assertEquals(Status.UNAVAILABLE, check(a, b).status());
        assertEquals(Status.MISMATCH, check(a, snapshot("consumer", 2, 1, new BitSet(), new BitSet())).status());
        assertEquals(Status.UNAVAILABLE, check(new Snapshot("worker", 0, new BitSet(),
                new BitSet(), new BitSet(), -1)).status());
        assertEquals(Status.UNAVAILABLE, check().status());
        assertEquals(Status.CONFIRMED, validate(List.of(a, b), false, false, Set.of()).status());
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
