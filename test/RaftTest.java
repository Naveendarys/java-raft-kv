import raft.*;

import java.io.*;
import java.net.URI;
import java.net.http.*;
import java.nio.file.*;
import java.util.*;
import java.util.stream.Stream;

import static raft.KvStore.Op.*;

public class RaftTest {
    static int failures = 0, passed = 0;
    static final RaftNode.Config SMALL = new RaftNode.Config(10, 2, 4, 1_000_000);
    static final RaftNode.Config SNAPSHOTTING = new RaftNode.Config(10, 2, 4, 8);

    interface Body { void run() throws Exception; }

    static void test(String name, Body body) {
        try {
            body.run();
            passed++;
            System.out.println("PASS " + name);
        } catch (Throwable t) {
            failures++;
            System.out.println("FAIL " + name + ": " + t);
        }
    }

    static void require(boolean c, String what) { Cluster.require(c, what); }

    static byte[] put(String k, String v) {
        return new KvStore.Command("", 0, PUT, k, v, "").encode();
    }

    static void propose(Cluster c, String k, String v) {
        c.awaitLeader().propose(put(k, v));
        c.run(20);
    }

    static boolean allHave(Cluster c, String k, String v) {
        return c.stores.values().stream().allMatch(s -> v.equals(s.data().get(k)));
    }

    public static void main(String[] args) throws Exception {
        test("elects exactly one leader", () -> {
            Cluster c = new Cluster(5, 1, SMALL);
            c.awaitLeader();
            c.run(100);
            require(c.nodes.values().stream().filter(n -> n.role() == RaftNode.Role.LEADER).count() == 1, "leaders");
        });

        test("replicates writes to every node", () -> {
            Cluster c = new Cluster(3, 2, SMALL);
            propose(c, "a", "1");
            require(allHave(c, "a", "1"), "not replicated");
        });

        test("elects a new leader after a crash and keeps data", () -> {
            Cluster c = new Cluster(3, 3, SMALL);
            propose(c, "a", "1");
            int old = c.awaitLeader().id();
            c.crash(old);
            propose(c, "b", "2");
            require(c.awaitLeader().id() != old, "same leader");
            c.start(old);
            c.run(100);
            require(allHave(c, "a", "1") && allHave(c, "b", "2"), "data lost");
        });

        test("minority partition cannot commit and its writes are discarded", () -> {
            Cluster c = new Cluster(5, 4, SMALL);
            RaftNode old = c.awaitLeader();
            c.isolated.add(old.id());
            c.isolated.add(old.id() % 5 + 1);
            old.propose(put("x", "stale"));
            c.run(100);
            require(c.stores.values().stream().noneMatch(s -> s.data().containsKey("x")), "minority committed");
            require(old.role() != RaftNode.Role.LEADER, "cut off leader did not step down");
            propose(c, "x", "fresh");
            c.heal();
            c.run(200);
            require(allHave(c, "x", "fresh"), "did not converge");
        });

        test("no progress without a majority", () -> {
            Cluster c = new Cluster(3, 5, SMALL);
            c.awaitLeader();
            c.crash(1);
            c.crash(2);
            c.run(200);
            require(c.leader() == null, "a lone node stayed or became leader");
        });

        test("PreVote stops a rejoining node from raising the term", () -> {
            Cluster c = new Cluster(3, 6, SMALL);
            RaftNode leader = c.awaitLeader();
            long term = leader.term();
            int victim = leader.id() % 3 + 1;
            c.isolated.add(victim);
            c.run(500);
            c.heal();
            c.run(100);
            require(leader.role() == RaftNode.Role.LEADER && leader.term() == term, "leader was disrupted");
        });

        test("a node that fell far behind catches up from a snapshot", () -> {
            Cluster c = new Cluster(3, 7, SNAPSHOTTING);
            int slow = c.awaitLeader().id() % 3 + 1;
            c.crash(slow);
            for (int i = 0; i < 40; i++) propose(c, "k" + i, "v" + i);
            require(c.disks.get(c.awaitLeader().id()).snapshotIndex() > 0, "no snapshot taken");
            c.start(slow);
            c.run(300);
            require(c.stores.get(slow).data().size() == 40, "has " + c.stores.get(slow).data().size());
        });

        test("retried command is applied once, even across a snapshot", () -> {
            KvStore s = new KvStore();
            byte[] first = new KvStore.Command("c1", 1, CAS, "n", "2", "1").encode();
            s.apply(put("n", "1"));
            KvStore.Result r = s.apply(first);
            s.apply(put("n", "1"));
            KvStore copy = new KvStore();
            copy.restore(s.snapshot());
            require(copy.apply(first).equals(r) && copy.data().get("n").equals("1"), "applied twice");
        });

        test("Figure 8: an old term entry is not committed just because a majority has it", () -> {
            var disk = new MemoryStorage();
            disk.append(List.of(new Entry(1, new byte[0]), new Entry(2, new byte[0])));
            disk.saveVote(3, -1);
            var node = new RaftNode(1, List.of(1, 2, 3, 4, 5), disk, new KvStore(), (to, m) -> { },
                    new Random(1), SMALL, (i, t, cmd, res) -> { });
            while (node.role() != RaftNode.Role.PRE_CANDIDATE) node.tick();
            for (int p = 2; p <= 3; p++) node.handle(new Message.VoteReply(p, 4, true, true));
            for (int p = 2; p <= 3; p++) node.handle(new Message.VoteReply(p, 4, true, false));
            require(node.role() == RaftNode.Role.LEADER, "setup: not leader");
            for (int p = 2; p <= 3; p++) node.handle(new Message.AppendReply(p, 4, true, 2));
            require(node.commitIndex() == 0, "committed an old term entry by counting copies");
            for (int p = 2; p <= 3; p++) node.handle(new Message.AppendReply(p, 4, true, 3));
            require(node.commitIndex() == 3, "current term entry should commit everything before it");
        });

        test("linearizability checker rejects a stale read", () -> {
            var w = new Linearizability.Op(PUT, "1", "", 1, 2, new KvStore.Result(true, "1"));
            var stale = new Linearizability.Op(GET, "", "", 3, 4, new KvStore.Result(false, ""));
            var good = new Linearizability.Op(GET, "", "", 3, 4, new KvStore.Result(true, "1"));
            require(!Linearizability.check(List.of(w, stale)) && Linearizability.check(List.of(w, good)), "checker");
        });

        test("2000 chaos runs: crashes, partitions, loss, reordering, all linearizable", () -> {
            long operations = 0;
            for (int seed = 0; seed < 2000; seed++) {
                try {
                    operations += chaos(seed);
                } catch (Throwable t) {
                    throw new AssertionError("seed " + seed + ": " + t);
                }
            }
            System.out.println("     " + operations + " client operations completed");
            require(operations > 20_000, "too few operations completed to prove anything");
        });

        test("disk storage survives restart and cuts a torn write", () -> {
            Path dir = Files.createTempDirectory("raft");
            try (FileStorage s = new FileStorage(dir)) {
                s.saveVote(7, 2);
                s.append(List.of(new Entry(1, new byte[] {1}), new Entry(2, new byte[] {2}),
                        new Entry(2, new byte[] {3})));
                s.truncateFrom(3);
                s.append(List.of(new Entry(3, new byte[] {4})));
                s.saveSnapshot(1, 1, new byte[] {9});
            }
            Files.write(dir.resolve("log"), new byte[] {0, 0, 0, 50, 1, 2, 3}, StandardOpenOption.APPEND);
            try (FileStorage s = new FileStorage(dir)) {
                require(s.term() == 7 && s.votedFor() == 2, "vote");
                require(s.snapshotIndex() == 1 && s.snapshot()[0] == 9, "snapshot");
                require(s.lastIndex() == 3 && s.entry(3).command()[0] == 4, "log");
                s.append(List.of(new Entry(3, new byte[] {5})));
            }
            try (FileStorage s = new FileStorage(dir)) {
                require(s.lastIndex() == 4, "append after repair");
            }
        });

        test("messages survive the wire format", () -> {
            var bytes = new ByteArrayOutputStream();
            Message.write(new DataOutputStream(bytes), new Message.Append(1, 2, 3, 4,
                    List.of(new Entry(2, new byte[] {7})), 3));
            var m = (Message.Append) Message.read(new DataInputStream(new ByteArrayInputStream(bytes.toByteArray())));
            require(m.prevIndex() == 3 && m.commit() == 3 && m.entries().get(0).command()[0] == 7, "mismatch");
        });

        test("real cluster over TCP and HTTP: write, kill the leader, read", RaftTest::endToEnd);

        System.out.println(passed + " passed, " + failures + " failed");
        System.exit(failures == 0 ? 0 : 1);
    }

    /** Random clients against a random failing cluster. Returns how many operations got a reply. */
    static int chaos(long seed) {
        Cluster c = new Cluster(seed % 2 == 0 ? 3 : 5, seed, seed % 4 < 2 ? SMALL : SNAPSHOTTING);
        Random r = c.random;
        Map<String, List<Linearizability.Op>> history = new HashMap<>();
        Map<String, Object[]> waiting = new HashMap<>(); // client id -> key, command, start, node
        int[] completed = {0};
        c.watcher = (node, index, bytes, result) -> {
            for (var it = waiting.entrySet().iterator(); it.hasNext(); ) {
                Object[] w = it.next().getValue();
                KvStore.Command cmd = (KvStore.Command) w[1];
                if ((int) w[3] == node && Arrays.equals(bytes, cmd.encode())) { // the node asked replies
                    history.computeIfAbsent((String) w[0], k -> new ArrayList<>()).add(new Linearizability.Op(
                            cmd.op(), cmd.value(), cmd.expected(), (long) w[2], c.now * 2 + 1, result));
                    completed[0]++;
                    it.remove();
                }
            }
        };
        int issued = 0;
        for (int step = 0; step < 600; step++) {
            if (step % 40 == 0) {
                c.drop = r.nextDouble() * 0.15;
                c.duplicate = r.nextDouble() * 0.1;
                c.maxDelay = 1 + r.nextInt(5);
                c.isolated.clear();
                if (r.nextInt(3) == 0) c.isolated.add(1 + r.nextInt(c.size));
                if (r.nextInt(4) == 0 && c.nodes.size() > c.size / 2 + 1) c.crash(1 + r.nextInt(c.size));
                for (int i = 1; i <= c.size; i++) if (!c.nodes.containsKey(i) && r.nextInt(3) == 0) c.start(i);
            }
            // a client that waits too long gives up: its operation stays "maybe happened"
            for (var it = waiting.entrySet().iterator(); it.hasNext(); ) {
                Object[] w = it.next().getValue();
                if (c.now * 2 - (long) w[2] > 120) {
                    KvStore.Command cmd = (KvStore.Command) w[1];
                    if (cmd.op() != GET) history.computeIfAbsent((String) w[0], k -> new ArrayList<>()).add(
                            new Linearizability.Op(cmd.op(), cmd.value(), cmd.expected(), (long) w[2],
                                    Linearizability.NEVER, null));
                    it.remove();
                }
            }
            RaftNode leader = c.leader();
            if (leader != null && step % 5 == 0 && waiting.size() < 3 && issued < 60) {
                String id = "c" + issued++, key = "k" + r.nextInt(3);
                KvStore.Op op = KvStore.Op.values()[r.nextInt(4)];
                var cmd = new KvStore.Command(id, 1, op, key, "v" + r.nextInt(3), "v" + r.nextInt(3));
                waiting.put(id, new Object[] {key, cmd, c.now * 2, leader.id()});
                leader.propose(cmd.encode());
            }
            c.step();
        }
        for (Object[] w : waiting.values()) {
            KvStore.Command cmd = (KvStore.Command) w[1];
            if (cmd.op() != GET) history.computeIfAbsent((String) w[0], k -> new ArrayList<>()).add(
                    new Linearizability.Op(cmd.op(), cmd.value(), cmd.expected(), (long) w[2],
                            Linearizability.NEVER, null));
        }
        history.forEach((key, ops) -> require(Linearizability.check(ops), "not linearizable on " + key + " " + ops));
        // once the faults stop, every node must end up with identical data
        c.heal();
        c.run(400);
        c.awaitLeader().propose(put("end", "1"));
        c.run(200);
        require(c.stores.values().stream().map(KvStore::data).distinct().count() == 1, "replicas differ");
        require(c.stores.values().stream().allMatch(s -> "1".equals(s.data().get("end"))), "cluster stuck");
        return completed[0];
    }

    static void endToEnd() throws Exception {
        Path root = Files.createTempDirectory("cluster");
        Server[] servers = new Server[4];
        for (int i = 1; i <= 3; i++) servers[i] = new Server(i, 3, 17000, 18000, root.resolve("n" + i));
        HttpClient http = HttpClient.newHttpClient();
        try {
            int leader = write(http, servers, "PUT", "color", "blue");
            servers[leader].close();
            servers[leader] = null;
            int next = write(http, servers, "PUT", "size", "large");
            require(next != leader, "dead node answered");
            var got = http.send(request(next, "color").GET().build(), HttpResponse.BodyHandlers.ofString());
            require(got.body().trim().equals("blue"), "lost data: " + got.body());
        } finally {
            for (Server s : servers) if (s != null) s.close();
        }
    }

    static HttpRequest.Builder request(int node, String key) {
        return HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + (18000 + node) + "/kv/" + key));
    }

    /** Tries each live node until the leader accepts. Returns the leader's id. */
    static int write(HttpClient http, Server[] servers, String method, String key, String value) throws Exception {
        for (int attempt = 0; attempt < 200; attempt++) {
            for (int i = 1; i <= 3; i++) {
                if (servers[i] == null) continue;
                var res = http.send(request(i, key).method(method, HttpRequest.BodyPublishers.ofString(value)).build(),
                        HttpResponse.BodyHandlers.ofString());
                if (res.statusCode() == 200) return i;
            }
            Thread.sleep(50);
        }
        throw new AssertionError("no leader accepted the write");
    }
}
