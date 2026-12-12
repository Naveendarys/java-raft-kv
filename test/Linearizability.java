import raft.KvStore;

import java.util.*;

/**
 * Checks that a history of operations on one key could have happened one at a time, each at a
 * single instant between its call and its reply (Wing and Gong's search, with memoisation).
 */
final class Linearizability {
    static final long NEVER = Long.MAX_VALUE;

    /** end == NEVER means no reply arrived: the operation may have happened at any time, or not at all. */
    record Op(KvStore.Op kind, String value, String expected, long start, long end, KvStore.Result result) { }

    static boolean check(List<Op> history) {
        if (history.size() > 63) throw new IllegalArgumentException("history too long");
        long required = 0;
        for (int i = 0; i < history.size(); i++) if (history.get(i).end() != NEVER) required |= 1L << i;
        return search(history, 0, null, required, new HashSet<>());
    }

    private static boolean search(List<Op> h, long done, String state, long required, Set<String> seen) {
        if ((done & required) == required) return true;
        if (!seen.add(done + "|" + state)) return false;
        long earliestEnd = NEVER;
        for (int i = 0; i < h.size(); i++) {
            if ((done & 1L << i) == 0) earliestEnd = Math.min(earliestEnd, h.get(i).end());
        }
        for (int i = 0; i < h.size(); i++) {
            Op op = h.get(i);
            if ((done & 1L << i) != 0 || op.start() > earliestEnd) continue;
            String after = state;
            KvStore.Result expectedResult;
            switch (op.kind()) {
                case GET -> expectedResult = new KvStore.Result(state != null, state == null ? "" : state);
                case PUT -> {
                    after = op.value();
                    expectedResult = new KvStore.Result(true, op.value());
                }
                case DELETE -> {
                    after = null;
                    expectedResult = new KvStore.Result(state != null, "");
                }
                default -> {
                    boolean match = op.expected().equals(state);
                    if (match) after = op.value();
                    expectedResult = new KvStore.Result(match, after == null ? "" : after);
                }
            }
            if (op.end() != NEVER && !expectedResult.equals(op.result())) continue;
            if (search(h, done | 1L << i, after, required, seen)) return true;
        }
        return false;
    }
}
