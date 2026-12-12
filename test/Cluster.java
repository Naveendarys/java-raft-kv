import raft.*;

import java.util.*;

/** A whole cluster in one thread with a hostile network. The same seed gives the same run. */
final class Cluster {
    private record Packet(long due, int to, Message message) { }

    final int size;
    final Random random;
    final RaftNode.Config config;
    final Map<Integer, RaftNode> nodes = new TreeMap<>();
    final Map<Integer, Storage> disks = new TreeMap<>();
    final Map<Integer, KvStore> stores = new TreeMap<>();
    private final List<Packet> network = new ArrayList<>();
    final Set<Integer> isolated = new HashSet<>();
    double drop, duplicate;
    int maxDelay = 1;
    long now;

    // invariants
    private final Map<Long, Integer> leaderOfTerm = new HashMap<>();
    final Map<Long, String> committed = new TreeMap<>();
    interface Watcher { void applied(int node, long index, byte[] command, KvStore.Result result); }
    Watcher watcher = (n, i, c, r) -> { };

    Cluster(int size, long seed, RaftNode.Config config) {
        this.size = size;
        this.random = new Random(seed);
        this.config = config;
        for (int i = 1; i <= size; i++) {
            disks.put(i, new MemoryStorage());
            start(i);
        }
    }

    void start(int id) {
        List<Integer> ids = new ArrayList<>();
        for (int i = 1; i <= size; i++) ids.add(i);
        KvStore store = new KvStore();
        stores.put(id, store);
        nodes.put(id, new RaftNode(id, ids, disks.get(id), store, this::send, random, config,
                (index, term, command, result) -> {
                    String value = term + ":" + Arrays.toString(command);
                    String before = committed.putIfAbsent(index, value);
                    require(before == null || before.equals(value), "two nodes applied different entries at " + index);
                    watcher.applied(id, index, command, result);
                }));
    }

    void crash(int id) {
        nodes.remove(id); // memory is lost, the disk stays
        stores.remove(id);
    }

    private void send(int to, Message m) {
        if (isolated.contains(to) != isolated.contains(m.from())) return;
        if (random.nextDouble() < drop) return;
        network.add(new Packet(now + 1 + random.nextInt(maxDelay), to, m));
        if (random.nextDouble() < duplicate) network.add(new Packet(now + 1 + random.nextInt(maxDelay), to, m));
    }

    void step() {
        now++;
        List<Packet> due = new ArrayList<>();
        network.removeIf(p -> p.due() <= now && due.add(p));
        Collections.shuffle(due, random);
        for (Packet p : due) {
            RaftNode n = nodes.get(p.to());
            if (n != null && isolated.contains(p.to()) == isolated.contains(p.message().from())) n.handle(p.message());
        }
        nodes.values().forEach(RaftNode::tick);
        for (RaftNode n : nodes.values()) {
            if (n.role() == RaftNode.Role.LEADER) {
                Integer other = leaderOfTerm.putIfAbsent(n.term(), n.id());
                require(other == null || other == n.id(), "two leaders in term " + n.term());
            }
        }
    }

    void run(int steps) {
        for (int i = 0; i < steps; i++) step();
    }

    /** The leader with the highest term, or null. */
    RaftNode leader() {
        return nodes.values().stream().filter(n -> n.role() == RaftNode.Role.LEADER)
                .max(Comparator.comparingLong(RaftNode::term)).orElse(null);
    }

    RaftNode awaitLeader() {
        for (int i = 0; i < 2000; i++) {
            RaftNode l = leader();
            if (l != null && !isolated.contains(l.id())) return l;
            step();
        }
        throw new AssertionError("no leader elected");
    }

    void heal() {
        isolated.clear();
        drop = 0;
        duplicate = 0;
        maxDelay = 1;
        for (int i = 1; i <= size; i++) if (!nodes.containsKey(i)) start(i);
    }

    static void require(boolean condition, String what) {
        if (!condition) throw new AssertionError(what);
    }
}
