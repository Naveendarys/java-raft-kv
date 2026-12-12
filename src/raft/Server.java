package raft;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;

import java.io.*;
import java.net.*;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.*;
import java.util.concurrent.*;

/**
 * One cluster member: TCP between nodes, HTTP for clients, one thread that owns the RaftNode.
 * No authentication or TLS, so it listens on localhost only.
 */
public final class Server implements AutoCloseable {
    private static final int TICK_MILLIS = 30;
    private static final int MAX_VALUE = 16 * 1024;

    private final ScheduledExecutorService core = Executors.newSingleThreadScheduledExecutor();
    private final ExecutorService io = Executors.newVirtualThreadPerTaskExecutor();
    private final Map<Integer, BlockingQueue<Message>> outboxes = new HashMap<>();
    private final Map<Long, Pending> pending = new HashMap<>(); // used by the core thread only
    private final Set<Socket> sockets = ConcurrentHashMap.newKeySet();
    private final FileStorage storage;
    private final RaftNode node;
    private final ServerSocket peerSocket;
    private final HttpServer http;
    private final int id;

    private record Pending(long term, CompletableFuture<KvStore.Result> future) { }

    public Server(int id, int nodes, int peerBasePort, int httpBasePort, Path dataDir) throws IOException {
        this.id = id;
        this.storage = new FileStorage(dataDir);
        List<Integer> ids = new ArrayList<>();
        for (int i = 1; i <= nodes; i++) ids.add(i);
        this.node = new RaftNode(id, ids, storage, new KvStore(), this::send, new Random(),
                RaftNode.Config.DEFAULT, this::applied);

        peerSocket = new ServerSocket();
        peerSocket.setReuseAddress(true);
        peerSocket.bind(new InetSocketAddress("127.0.0.1", peerBasePort + id));
        io.submit(this::acceptPeers);
        for (int peer : ids) {
            if (peer == id) continue;
            BlockingQueue<Message> queue = new ArrayBlockingQueue<>(256);
            outboxes.put(peer, queue);
            io.submit(() -> deliver(queue, peerBasePort + peer));
        }
        http = HttpServer.create(new InetSocketAddress("127.0.0.1", httpBasePort + id), 0);
        http.createContext("/", this::handle);
        http.setExecutor(io);
        http.start();
        core.scheduleAtFixedRate(() -> guarded(node::tick), TICK_MILLIS, TICK_MILLIS, TimeUnit.MILLISECONDS);
    }

    /** A storage failure must stop the node: continuing could break the promises it has made. */
    private void guarded(Runnable step) {
        try {
            step.run();
        } catch (Throwable t) {
            t.printStackTrace();
            Runtime.getRuntime().halt(1);
        }
    }

    private void send(int to, Message m) {
        outboxes.get(to).offer(m); // dropping when full is safe, Raft retries
    }

    private void deliver(BlockingQueue<Message> queue, int port) {
        while (!Thread.currentThread().isInterrupted()) {
            try (Socket s = new Socket()) {
                sockets.add(s);
                s.connect(new InetSocketAddress("127.0.0.1", port), 500);
                DataOutputStream out = new DataOutputStream(new BufferedOutputStream(s.getOutputStream()));
                while (true) Message.write(out, queue.take());
            } catch (IOException e) {
                queue.clear(); // stale messages are useless after a reconnect
                try {
                    Thread.sleep(100);
                } catch (InterruptedException stop) {
                    return;
                }
            } catch (InterruptedException stop) {
                return;
            }
        }
    }

    private void acceptPeers() {
        while (!peerSocket.isClosed()) {
            try {
                Socket s = peerSocket.accept();
                sockets.add(s);
                io.submit(() -> {
                    try (s) {
                        DataInputStream in = new DataInputStream(new BufferedInputStream(s.getInputStream()));
                        while (true) {
                            Message m = Message.read(in);
                            core.execute(() -> guarded(() -> node.handle(m)));
                        }
                    } catch (IOException | RejectedExecutionException closed) {
                        sockets.remove(s);
                    }
                });
            } catch (IOException e) {
                return;
            }
        }
    }

    private void applied(long index, long term, byte[] command, KvStore.Result result) {
        Pending p = pending.remove(index);
        if (p == null) return;
        if (p.term() == term) p.future().complete(result);
        else p.future().completeExceptionally(new IllegalStateException("leadership changed"));
    }

    private void handle(HttpExchange x) throws IOException {
        try (x) {
            String path = x.getRequestURI().getPath(), method = x.getRequestMethod();
            if (path.equals("/status")) {
                reply(x, 200, call(() -> "node=" + id + " role=" + node.role() + " term=" + node.term()
                        + " leader=" + node.leader() + " commit=" + node.commitIndex()));
                return;
            }
            String key = path.startsWith("/kv/") ? path.substring(4) : "";
            KvStore.Op op = switch (method) {
                case "GET" -> KvStore.Op.GET;
                case "PUT" -> KvStore.Op.PUT;
                case "DELETE" -> KvStore.Op.DELETE;
                case "POST" -> KvStore.Op.CAS;
                default -> null;
            };
            if (key.isEmpty() || key.length() > 256 || op == null) {
                reply(x, 404, "not found");
                return;
            }
            byte[] body = x.getRequestBody().readNBytes(MAX_VALUE + 1);
            String expected = x.getRequestHeaders().getFirst("If-Match");
            if (body.length > MAX_VALUE || (expected != null && expected.length() > MAX_VALUE)) {
                reply(x, 413, "value too large");
                return;
            }
            if (op == KvStore.Op.CAS && expected == null) {
                reply(x, 400, "compare and set needs an If-Match header");
                return;
            }
            String client = Objects.requireNonNullElse(x.getRequestHeaders().getFirst("X-Client-Id"), "");
            long seq;
            try {
                seq = Long.parseLong(Objects.requireNonNullElse(x.getRequestHeaders().getFirst("X-Seq"), "0"));
            } catch (NumberFormatException e) {
                reply(x, 400, "X-Seq must be a number");
                return;
            }
            if (client.length() > 64) {
                reply(x, 400, "X-Client-Id is too long");
                return;
            }
            byte[] command = new KvStore.Command(client, seq, op, key,
                    new String(body, StandardCharsets.UTF_8), Objects.requireNonNullElse(expected, "")).encode();
            submit(x, command, op);
        }
    }

    private void submit(HttpExchange x, byte[] command, KvStore.Op op) throws IOException {
        CompletableFuture<KvStore.Result> future = new CompletableFuture<>();
        core.execute(() -> guarded(() -> {
            if (node.role() != RaftNode.Role.LEADER) {
                future.completeExceptionally(new IllegalStateException("not the leader, leader=" + node.leader()));
                return;
            }
            // register before proposing: a single node cluster commits inside propose()
            long index = storage.lastIndex() + 1;
            pending.put(index, new Pending(node.term(), future));
            node.propose(command);
        }));
        try {
            KvStore.Result r = future.get(3, TimeUnit.SECONDS);
            if (r.ok()) reply(x, 200, r.value());
            else reply(x, op == KvStore.Op.CAS ? 412 : 404, r.value());
        } catch (ExecutionException e) {
            reply(x, 421, e.getCause().getMessage());
        } catch (TimeoutException e) {
            reply(x, 503, "timed out, the write may or may not have happened");
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    private String call(Callable<String> task) {
        try {
            return core.submit(task).get(2, TimeUnit.SECONDS);
        } catch (Exception e) {
            return "unavailable";
        }
    }

    private static void reply(HttpExchange x, int code, String text) throws IOException {
        byte[] body = (text + "\n").getBytes(StandardCharsets.UTF_8);
        x.sendResponseHeaders(code, body.length);
        x.getResponseBody().write(body);
    }

    @Override
    public void close() throws IOException {
        http.stop(0);
        core.shutdownNow();
        peerSocket.close();
        for (Socket s : sockets) s.close();
        io.shutdownNow();
        storage.close();
    }

    public static void main(String[] args) throws IOException {
        if (args.length < 1) {
            System.out.println("usage: java -cp out raft.Server <id> [nodes=3]");
            return;
        }
        int id = Integer.parseInt(args[0]);
        int nodes = args.length > 1 ? Integer.parseInt(args[1]) : 3;
        if (id < 1 || id > nodes) throw new IllegalArgumentException("id must be 1.." + nodes);
        new Server(id, nodes, 7000, 8000, Path.of("data", "node" + id));
        System.out.println("node " + id + " up, client API on http://127.0.0.1:" + (8000 + id));
    }
}
