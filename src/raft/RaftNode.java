package raft;

import java.util.*;
import java.util.function.BiConsumer;

/**
 * The consensus algorithm, with no threads, clocks or sockets of its own. Time arrives as tick()
 * and the network as handle(). The server drives it from one thread; the tests drive it from a
 * seeded simulator, so any failure can be replayed exactly. Not thread safe by design.
 */
public final class RaftNode {
    public enum Role { FOLLOWER, PRE_CANDIDATE, CANDIDATE, LEADER }

    public record Config(int electionTicks, int heartbeatTicks, int maxBatch, int snapshotEvery) {
        public static final Config DEFAULT = new Config(10, 2, 64, 1000);
    }

    /** Called once for every entry applied to the state machine, in log order. */
    public interface Listener {
        void applied(long index, long term, byte[] command, KvStore.Result result);
    }

    private final int id;
    private final List<Integer> peers;
    private final Storage storage;
    private final KvStore store;
    private final BiConsumer<Integer, Message> sender;
    private final Random random;
    private final Config config;
    private final Listener listener;

    private Role role = Role.FOLLOWER;
    private int leader = -1;
    private long commit, applied;
    private int ticks, timeout;
    private final Set<Integer> votes = new HashSet<>();
    private final Set<Integer> heard = new HashSet<>();
    private final Map<Integer, Long> next = new HashMap<>();
    private final Map<Integer, Long> match = new HashMap<>();

    public RaftNode(int id, List<Integer> peers, Storage storage, KvStore store,
                    BiConsumer<Integer, Message> sender, Random random, Config config, Listener listener) {
        this.id = id;
        this.peers = peers.stream().filter(p -> p != id).toList();
        this.storage = storage;
        this.store = store;
        this.sender = sender;
        this.random = random;
        this.config = config;
        this.listener = listener;
        store.restore(storage.snapshot());
        commit = applied = storage.snapshotIndex();
        resetTimer();
    }

    public Role role() { return role; }
    public int leader() { return leader; }
    public long term() { return storage.term(); }
    public long commitIndex() { return commit; }
    public int id() { return id; }

    /** Returns the log index of the command, or -1 if this node is not the leader. */
    public long propose(byte[] command) {
        if (role != Role.LEADER) return -1;
        storage.append(List.of(new Entry(term(), command)));
        long index = storage.lastIndex();
        peers.forEach(this::replicate);
        advanceCommit();
        return index;
    }

    public void tick() {
        ticks++;
        if (role == Role.LEADER) {
            if (ticks % config.heartbeatTicks() == 0) peers.forEach(this::replicate);
            if (ticks >= config.electionTicks()) {
                // a leader cut off from the majority steps down instead of serving forever
                if (!isMajority(heard.size() + 1)) becomeFollower(term(), -1);
                heard.clear();
                ticks = 0;
            }
        } else if (ticks >= timeout) {
            startPreVote();
        }
    }

    public void handle(Message m) {
        if (m instanceof Message.VoteRequest v) {
            onVoteRequest(v);
            return;
        }
        if (m.term() > term()) {
            boolean preGrant = m instanceof Message.VoteReply r && r.pre() && r.granted();
            if (!preGrant) becomeFollower(m.term(), -1);
        }
        switch (m) {
            case Message.VoteReply r -> onVoteReply(r);
            case Message.Append a -> onAppend(a);
            case Message.AppendReply r -> onAppendReply(r);
            case Message.Snapshot s -> onSnapshot(s);
            case Message.VoteRequest v -> throw new AssertionError();
        }
    }

    // ---- elections -------------------------------------------------------------------------

    private void startPreVote() {
        role = Role.PRE_CANDIDATE;
        leader = -1;
        votes.clear();
        votes.add(id);
        resetTimer();
        if (isMajority(1)) {
            startElection();
            return;
        }
        long last = storage.lastIndex();
        peers.forEach(p -> send(p, new Message.VoteRequest(id, term() + 1, last, storage.termAt(last), true)));
    }

    private void startElection() {
        role = Role.CANDIDATE;
        storage.saveVote(term() + 1, id);
        votes.clear();
        votes.add(id);
        resetTimer();
        if (isMajority(1)) {
            becomeLeader();
            return;
        }
        long last = storage.lastIndex();
        peers.forEach(p -> send(p, new Message.VoteRequest(id, term(), last, storage.termAt(last), false)));
    }

    private void onVoteRequest(Message.VoteRequest v) {
        long lastIndex = storage.lastIndex(), lastTerm = storage.termAt(lastIndex);
        boolean upToDate = v.lastTerm() > lastTerm || (v.lastTerm() == lastTerm && v.lastIndex() >= lastIndex);
        if (v.pre()) {
            // refuse while we still hear from a leader, so a rejoining node cannot disrupt the cluster
            boolean leaderAlive = role == Role.LEADER || (leader != -1 && ticks < config.electionTicks());
            boolean grant = v.term() > term() && upToDate && !leaderAlive;
            send(v.from(), new Message.VoteReply(id, grant ? v.term() : term(), grant, true));
            return;
        }
        if (v.term() > term()) becomeFollower(v.term(), -1);
        boolean grant = v.term() == term() && upToDate
                && (storage.votedFor() == -1 || storage.votedFor() == v.from());
        if (grant) {
            storage.saveVote(term(), v.from()); // durable before the reply leaves
            resetTimer();
        }
        send(v.from(), new Message.VoteReply(id, term(), grant, false));
    }

    private void onVoteReply(Message.VoteReply r) {
        if (!r.granted()) return;
        if (r.pre() && role == Role.PRE_CANDIDATE && r.term() == term() + 1) {
            votes.add(r.from());
            if (isMajority(votes.size())) startElection();
        } else if (!r.pre() && role == Role.CANDIDATE && r.term() == term()) {
            votes.add(r.from());
            if (isMajority(votes.size())) becomeLeader();
        }
    }

    private void becomeLeader() {
        role = Role.LEADER;
        leader = id;
        ticks = 0;
        heard.clear();
        for (int p : peers) {
            next.put(p, storage.lastIndex() + 1);
            match.put(p, 0L);
        }
        // entries from older terms can only be committed through an entry of this term (paper 5.4.2)
        propose(new byte[0]);
    }

    private void becomeFollower(long newTerm, int newLeader) {
        if (newTerm > term()) storage.saveVote(newTerm, -1);
        role = Role.FOLLOWER;
        leader = newLeader;
        resetTimer();
    }

    // ---- replication -----------------------------------------------------------------------

    private void replicate(int peer) {
        long from = next.get(peer);
        if (from <= storage.snapshotIndex()) {
            send(peer, new Message.Snapshot(id, term(), storage.snapshotIndex(), storage.snapshotTerm(),
                    storage.snapshot()));
            return;
        }
        List<Entry> batch = new ArrayList<>();
        for (long i = from; i <= storage.lastIndex() && batch.size() < config.maxBatch(); i++) {
            batch.add(storage.entry(i));
        }
        send(peer, new Message.Append(id, term(), from - 1, storage.termAt(from - 1), batch, commit));
    }

    private void onAppend(Message.Append a) {
        if (a.term() < term()) {
            send(a.from(), new Message.AppendReply(id, term(), false, 0));
            return;
        }
        becomeFollower(a.term(), a.from());
        long prev = a.prevIndex();
        if (prev > storage.lastIndex()) {
            send(a.from(), new Message.AppendReply(id, term(), false, storage.lastIndex() + 1));
            return;
        }
        if (prev > storage.snapshotIndex() && storage.termAt(prev) != a.prevTerm()) {
            long conflict = storage.termAt(prev), i = prev; // skip the whole conflicting term
            while (i - 1 > storage.snapshotIndex() && storage.termAt(i - 1) == conflict) i--;
            send(a.from(), new Message.AppendReply(id, term(), false, i));
            return;
        }
        long index = prev;
        List<Entry> fresh = new ArrayList<>();
        for (Entry e : a.entries()) {
            index++;
            if (index <= storage.snapshotIndex()) continue;
            if (fresh.isEmpty() && index <= storage.lastIndex()) {
                if (storage.termAt(index) == e.term()) continue; // already have it, e.g. a duplicate
                storage.truncateFrom(index);
            }
            fresh.add(e);
        }
        if (!fresh.isEmpty()) storage.append(fresh);
        long newCommit = Math.min(a.commit(), index);
        if (newCommit > commit) {
            commit = newCommit;
            applyCommitted();
        }
        send(a.from(), new Message.AppendReply(id, term(), true, index));
    }

    private void onAppendReply(Message.AppendReply r) {
        if (role != Role.LEADER || r.term() != term()) return;
        heard.add(r.from());
        if (r.success()) {
            if (r.index() > match.get(r.from())) {
                match.put(r.from(), r.index());
                next.put(r.from(), r.index() + 1);
                advanceCommit();
                if (r.index() < storage.lastIndex()) replicate(r.from());
            }
        } else {
            long retry = Math.max(match.get(r.from()) + 1, Math.min(r.index(), next.get(r.from()) - 1));
            next.put(r.from(), Math.max(1, retry));
            replicate(r.from());
        }
    }

    private void onSnapshot(Message.Snapshot s) {
        if (s.term() < term()) {
            send(s.from(), new Message.AppendReply(id, term(), false, 0));
            return;
        }
        becomeFollower(s.term(), s.from());
        if (s.index() > commit) {
            storage.saveSnapshot(s.index(), s.snapshotTerm(), s.data());
            store.restore(s.data());
            commit = applied = s.index();
        }
        send(s.from(), new Message.AppendReply(id, term(), true, s.index()));
    }

    private void advanceCommit() {
        for (long n = storage.lastIndex(); n > commit && storage.termAt(n) == term(); n--) {
            long index = n;
            long copies = 1 + peers.stream().filter(p -> match.get(p) >= index).count();
            if (isMajority(copies)) {
                commit = n;
                applyCommitted();
                break;
            }
        }
    }

    private void applyCommitted() {
        while (applied < commit) {
            Entry e = storage.entry(++applied);
            KvStore.Result result = e.command().length == 0 ? null : store.apply(e.command());
            listener.applied(applied, e.term(), e.command(), result);
        }
        if (applied - storage.snapshotIndex() >= config.snapshotEvery()) {
            storage.saveSnapshot(applied, storage.termAt(applied), store.snapshot());
        }
    }

    private boolean isMajority(long count) {
        return count > (peers.size() + 1) / 2;
    }

    private void resetTimer() {
        ticks = 0;
        timeout = config.electionTicks() + random.nextInt(config.electionTicks());
    }

    private void send(int to, Message m) {
        sender.accept(to, m);
    }
}
