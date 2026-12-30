package exchange.core2.collections.affinity;

import org.junit.Test;

import java.util.BitSet;

import static exchange.core2.collections.affinity.CpuSetsTest.bits;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

/**
 * Core lookup also works where the calling thread cannot be pinned.
 */
public class CoreTopologyTest {

    @Test
    public void siblingsNeedNotBeAdjacent() {
        final BitSet siblings = bits(4, 20);
        final AffinityPlatform platform = new Topology(siblings);
        final BitSet core = CpuAffinity.coreOf(4, platform);
        assertEquals(bits(4, 20), core);
        core.clear();
        assertEquals(bits(4, 20), CpuAffinity.coreOf(20, platform));
    }

    @Test
    public void singleCpuAndUnknownTopology() {
        assertEquals(bits(7), CpuAffinity.coreOf(7, new Topology(bits(7))));
        assertEquals(bits(7), CpuAffinity.coreOf(7, null));
        assertTrue(CpuAffinity.coreOf(-1).isEmpty());
        assertTrue(CpuAffinity.coreOf(7).get(7));
    }

    private record Topology(BitSet siblings) implements AffinityPlatform {
        @Override
        public BitSet coreOf(int cpu) {
            assertTrue(siblings.get(cpu));
            return siblings;
        }

        @Override
        public BitSet isolatedCpus() {
            throw new AssertionError();
        }

        @Override
        public BitSet pin(int cpu) {
            throw new AssertionError();
        }

        @Override
        public boolean restore(BitSet mask) {
            throw new AssertionError();
        }
    }
}
