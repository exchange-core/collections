package exchange.core2.collections.affinity;

import java.io.IOException;
import java.nio.file.DirectoryStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.BitSet;
import java.util.HashSet;
import java.util.List;
import java.util.Objects;
import java.util.Set;

/**
 * Read-only startup diagnostics for platform threads. Capture each worker on that worker,
 * after pinning, then validate the resulting snapshots on a coordinator.
 */
public final class ThreadPlacement {

    private ThreadPlacement() {
    }

    public enum Status { CONFIRMED, UNAVAILABLE, MISMATCH }

    /** Optional pairwise topology checks; distinct logical CPUs are always required. */
    public enum Check {
        /** Require distinct physical cores except for explicit SMT pairs. */
        DISTINCT_PHYSICAL_CORES,
        /** Require all workers to share their last-level cache. */
        COMMON_LAST_LEVEL_CACHE
    }

    /**
     * Observed placement at one instant; requested CPU -1 means unspecified. An empty
     * set or NUMA node -1 means information is unavailable, not a synthetic topology.
     * A snapshot owns its CPU sets, and accessors return copies.
     */
    public record Snapshot(String role, int requestedCpu, BitSet effectiveMask,
                           BitSet physicalCore, BitSet lastLevelCache, int numaNode) {

        public Snapshot {
            Objects.requireNonNull(role);
            if (role.isBlank() || requestedCpu < -1 || numaNode < -1) {
                throw new IllegalArgumentException("invalid placement snapshot");
            }
            effectiveMask = (BitSet) effectiveMask.clone();
            physicalCore = (BitSet) physicalCore.clone();
            lastLevelCache = (BitSet) lastLevelCache.clone();
            if (effectiveMask.cardinality() == 1) {
                final int cpu = effectiveMask.nextSetBit(0);
                if ((!physicalCore.isEmpty() && !physicalCore.get(cpu))
                        || (!lastLevelCache.isEmpty() && !lastLevelCache.get(cpu))) {
                    throw new IllegalArgumentException("reported topology must contain the effective CPU");
                }
            }
        }

        @Override
        public BitSet effectiveMask() {
            return (BitSet) effectiveMask.clone();
        }

        @Override
        public BitSet physicalCore() {
            return (BitSet) physicalCore.clone();
        }

        @Override
        public BitSet lastLevelCache() {
            return (BitSet) lastLevelCache.clone();
        }

        private int cpu() {
            return effectiveMask.cardinality() == 1 ? effectiveMask.nextSetBit(0) : -1;
        }

        @Override
        public String toString() {
            return role + ": requested=" + (requestedCpu < 0 ? "unspecified" : requestedCpu)
                    + ", effective=" + format(effectiveMask) + ", core=" + format(physicalCore)
                    + ", cache=" + format(lastLevelCache) + ", node=" + (numaNode < 0 ? "unknown" : numaNode);
        }
    }

    /** An unordered pair of roles allowed to share a physical core, not a logical CPU. */
    public record SmtPair(String first, String second) {
        public SmtPair {
            Objects.requireNonNull(first);
            Objects.requireNonNull(second);
            if (first.equals(second) || first.isBlank() || second.isBlank()) {
                throw new IllegalArgumentException("SMT pair must have distinct, nonblank roles");
            }
            if (first.compareTo(second) > 0) {
                final String tmp = first;
                first = second;
                second = tmp;
            }
        }
    }

    /** A failed or unavailable constraint, with the affected roles and a reason. */
    public record Finding(Status status, List<String> roles, String reason) {
        public Finding {
            roles = List.copyOf(roles);
        }
    }

    /** Structured results and a compact human-readable startup report. */
    public record Result(Status status, List<Snapshot> snapshots, List<Finding> findings) {
        public Result {
            snapshots = List.copyOf(snapshots);
            findings = List.copyOf(findings);
        }

        @Override
        public String toString() {
            final StringBuilder text = new StringBuilder(status.toString());
            snapshots.forEach(s -> text.append('\n').append(s));
            findings.forEach(f -> text.append('\n').append(f.status()).append(' ')
                    .append(f.roles()).append(": ").append(f.reason()));
            return text.toString();
        }
    }

    /**
     * Capture the calling platform thread's effective affinity mask on Linux, not the
     * CPU requested in a reservation or the process's first thread. No pinning or
     * reservation occurs. Other operating systems and virtual threads report unknown.
     */
    public static Snapshot capture(String role, int requestedCpu) {
        if (!System.getProperty("os.name", "").startsWith("Linux") || Thread.currentThread().isVirtual()) {
            return unknown(role, requestedCpu, new BitSet());
        }
        return read(role, requestedCpu, Path.of("/proc/thread-self/status"), Path.of("/sys/devices/system/cpu"));
    }

    /** Capture using the calling thread's name as the role. */
    public static Snapshot capture(int requestedCpu) {
        final Thread thread = Thread.currentThread();
        final String role = thread.getName().isBlank() ? "thread-" + thread.threadId() : thread.getName();
        return capture(role, requestedCpu);
    }

    static Snapshot read(String role, int requestedCpu, Path status, Path sysfs) {
        BitSet mask;
        try {
            final String prefix = "Cpus_allowed_list:";
            mask = Files.readAllLines(status).stream()
                    .filter(line -> line.startsWith(prefix))
                    .findFirst()
                    .map(line -> CpuSets.parseList(line.substring(prefix.length())))
                    .orElseGet(BitSet::new);
        } catch (IOException | RuntimeException e) {
            mask = new BitSet();
        }
        if (mask.cardinality() != 1) {
            return unknown(role, requestedCpu, mask);
        }
        final int cpu = mask.nextSetBit(0);
        final Path dir = sysfs.resolve("cpu" + cpu);
        final Path topology = dir.resolve("topology");
        BitSet core = CpuSets.readList(topology.resolve("core_cpus_list"));
        if (core.isEmpty()) {
            core = CpuSets.readList(topology.resolve("thread_siblings_list"));
        }
        if (!core.get(cpu)) {
            core.clear();
        }
        return new Snapshot(role, requestedCpu, mask, core, reportedCache(dir, cpu), reportedNode(dir));
    }

    private static Snapshot unknown(String role, int requestedCpu, BitSet mask) {
        return new Snapshot(role, requestedCpu, mask, new BitSet(), new BitSet(), -1);
    }

    private static BitSet reportedCache(Path cpuDir, int cpu) {
        int highest = -1;
        BitSet shared = new BitSet();
        try (DirectoryStream<Path> entries = Files.newDirectoryStream(cpuDir.resolve("cache"), "index*")) {
            for (Path entry : entries) {
                final int level = Integer.parseInt(Files.readString(entry.resolve("level")).trim());
                if (level <= 0) return new BitSet();
                if (level < highest) continue;
                final BitSet set = CpuSets.readList(entry.resolve("shared_cpu_list"));
                if (!set.get(cpu)) set.clear();
                if (level > highest) {
                    highest = level;
                    shared = set;
                } else if (!shared.equals(set)) {
                    shared.clear();
                }
            }
        } catch (IOException | RuntimeException e) {
            return new BitSet();
        }
        return shared;
    }

    private static int reportedNode(Path cpuDir) {
        int node = -1;
        try (DirectoryStream<Path> nodes = Files.newDirectoryStream(cpuDir, "node*")) {
            for (Path entry : nodes) {
                if (!Files.isDirectory(entry)) continue;
                final int n = Integer.parseInt(entry.getFileName().toString().substring(4));
                if (n < 0 || (node >= 0 && node != n)) return -1;
                node = n;
            }
        } catch (IOException | RuntimeException e) {
            return -1;
        }
        return node;
    }

    /**
     * Check that each observed mask contains exactly one CPU, matches its requested CPU if
     * specified, uses a distinct logical CPU, and satisfies the selected pairwise group constraints.
     * A pair's selected topology check is unavailable only when neither snapshot reports the
     * required topology. A known mismatch takes precedence. Roles must be unique within the
     * group. The SMT exceptions only relax the distinct-core check.
     */
    public static Result validate(List<Snapshot> workers, Set<Check> checks, Set<SmtPair> allowedSmtPairs) {
        final List<Snapshot> snapshots = List.copyOf(workers);
        final Set<Check> selected = Set.copyOf(checks);
        final Set<SmtPair> allowed = Set.copyOf(allowedSmtPairs);
        final List<Finding> findings = new ArrayList<>();
        final Set<String> roles = new HashSet<>();
        if (snapshots.isEmpty()) {
            findings.add(new Finding(Status.UNAVAILABLE, List.of(), "no worker snapshots"));
        }
        for (Snapshot s : snapshots) {
            if (!roles.add(s.role())) throw new IllegalArgumentException("duplicate role " + s.role());
            if (s.effectiveMask.isEmpty()) {
                add(findings, Status.UNAVAILABLE, "effective CPU mask unknown", s);
            } else if (s.cpu() < 0) {
                add(findings, Status.MISMATCH, "effective mask is not a single CPU", s);
            } else if (s.requestedCpu() >= 0 && s.cpu() != s.requestedCpu()) {
                add(findings, Status.MISMATCH, "requested CPU differs from effective CPU", s);
            }
        }
        for (SmtPair pair : allowed) {
            if (!roles.contains(pair.first()) || !roles.contains(pair.second())) {
                throw new IllegalArgumentException("unknown role in SMT exception " + pair);
            }
        }
        for (int i = 0; i < snapshots.size(); i++) {
            final Snapshot a = snapshots.get(i);
            for (int j = i + 1; j < snapshots.size(); j++) {
                final Snapshot b = snapshots.get(j);
                if (a.cpu() < 0 || b.cpu() < 0) continue; // already reported above
                if (a.cpu() == b.cpu()) {
                    add(findings, Status.MISMATCH, "same logical CPU", a, b);
                } else if (selected.contains(Check.DISTINCT_PHYSICAL_CORES)
                        && !allowed.contains(new SmtPair(a.role(), b.role()))) {
                    if (a.physicalCore.isEmpty() && b.physicalCore.isEmpty()) {
                        add(findings, Status.UNAVAILABLE, "physical core topology unknown", a, b);
                    } else if (sharedPhysicalCore(a, b)) {
                        add(findings, Status.MISMATCH, "shared physical core", a, b);
                    }
                }
                if (selected.contains(Check.COMMON_LAST_LEVEL_CACHE)) {
                    if (a.lastLevelCache.isEmpty() && b.lastLevelCache.isEmpty()) {
                        add(findings, Status.UNAVAILABLE, "last-level cache topology unknown", a, b);
                    } else if (!sharedLastLevelCache(a, b)) {
                        add(findings, Status.MISMATCH, "different last-level caches", a, b);
                    }
                }
            }
        }
        final Status status = findings.stream().anyMatch(f -> f.status() == Status.MISMATCH) ? Status.MISMATCH
                : findings.isEmpty() ? Status.CONFIRMED : Status.UNAVAILABLE;
        return new Result(status, snapshots, findings);
    }

    private static boolean sharedPhysicalCore(Snapshot a, Snapshot b) {
        // Each reported set includes the worker's CPU. When both sets are known,
        // preserve the conservative overlap check even for inconsistent snapshots.
        return a.physicalCore.get(b.cpu()) || b.physicalCore.get(a.cpu())
                || a.physicalCore.intersects(b.physicalCore);
    }

    private static boolean sharedLastLevelCache(Snapshot a, Snapshot b) {
        // Either known set locates the other CPU; two known sets must agree.
        if (a.lastLevelCache.isEmpty()) return b.lastLevelCache.get(a.cpu());
        if (b.lastLevelCache.isEmpty()) return a.lastLevelCache.get(b.cpu());
        return a.lastLevelCache.equals(b.lastLevelCache);
    }

    private static void add(List<Finding> findings, Status status, String reason, Snapshot... snapshots) {
        findings.add(new Finding(status, Arrays.stream(snapshots).map(Snapshot::role).toList(), reason));
    }

    private static String format(BitSet cpus) {
        return cpus.isEmpty() ? "unknown" : CpuSets.toList(cpus);
    }
}
