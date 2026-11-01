package raftkv.transport;

import org.junit.jupiter.api.Test;
import raftkv.proto.AppendEntries;
import raftkv.proto.RaftMessage;
import raftkv.transport.sim.SimNetwork;
import raftkv.transport.sim.SimScheduler;

import java.util.ArrayList;
import java.util.List;
import java.util.Random;

import static org.junit.jupiter.api.Assertions.*;

class SimNetworkTest {

    /** Three nodes gossip random messages over a lossy, reordering network. */
    private static String run(long seed) {
        SimScheduler sched = new SimScheduler();
        SimNetwork net = new SimNetwork(sched, seed).dropRate(0.2).delay(1, 20).longDelays(0.1, 200).recordTrace();
        List<SimScheduler.Actor> actors = new ArrayList<>();
        Random r = new Random(seed ^ 0x5eed);
        for (int i = 0; i < 3; i++) {
            SimScheduler.Actor a = sched.newActor("n" + i);
            actors.add(a);
            int id = i;
            Transport t = net.transport(i, a);
            t.start(m -> {
                if (m.getTerm() < 200) {
                    t.send(m.toBuilder().setFrom(id).setTo(r.nextInt(3)).setTerm(m.getTerm() + 1).build());
                }
            });
        }
        for (int i = 0; i < 20; i++) {
            int from = i % 3;
            net.transport(from, actors.get(from)).send(RaftMessage.newBuilder().setFrom(from).setTo((i + 1) % 3)
                    .setTerm(i).setAppendEntries(AppendEntries.newBuilder().setPrevLogIndex(i)).build());
        }
        sched.runUntil(60_000);
        return net.trace() + "#" + net.traceHash();
    }

    @Test
    void sameSeedReplaysExactlySameMessageOrder() {
        for (long seed = 1; seed <= 20; seed++) {
            assertEquals(run(seed), run(seed), "seed " + seed);
        }
    }

    @Test
    void differentSeedsDiffer() {
        assertNotEquals(run(1), run(2));
    }

    @Test
    void partitionsBlockAndHealRestores() {
        SimScheduler sched = new SimScheduler();
        SimNetwork net = new SimNetwork(sched, 1);
        List<Integer> got = new ArrayList<>();
        SimScheduler.Actor a = sched.newActor("a");
        net.register(1, a, o -> got.add((Integer) o));
        net.partition(new int[]{0}, new int[]{1});
        net.send(0, 1, 1);
        sched.runUntil(100);
        assertTrue(got.isEmpty());
        net.heal();
        net.send(0, 1, 2);
        sched.runUntil(200);
        assertEquals(List.of(2), got);
        net.setLinkBlocked(0, 1, true);
        net.send(0, 1, 3);
        net.send(1, 0, 4);
        sched.runUntil(300);
        assertEquals(List.of(2), got);
    }

    @Test
    void killedActorReceivesNothing() {
        SimScheduler sched = new SimScheduler();
        SimNetwork net = new SimNetwork(sched, 1);
        List<Object> got = new ArrayList<>();
        SimScheduler.Actor a = sched.newActor("a");
        net.register(1, a, got::add);
        a.schedule(50, () -> got.add("timer"));
        a.kill();
        net.send(0, 1, "x");
        sched.runUntil(100);
        assertTrue(got.isEmpty());
    }

    @Test
    void dropRateIsRoughlyRespected() {
        SimScheduler sched = new SimScheduler();
        SimNetwork net = new SimNetwork(sched, 42).dropRate(0.15);
        int[] got = {0};
        net.register(1, sched.newActor("a"), o -> got[0]++);
        for (int i = 0; i < 10_000; i++) {
            net.send(0, 1, i);
        }
        sched.runUntil(1000);
        assertEquals(8500, got[0], 300);
    }
}
