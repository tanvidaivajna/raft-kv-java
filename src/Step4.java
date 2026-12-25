import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.TreeMap;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;

/**
 * STEP 4: Log replication -> a real replicated key-value store.
 *
 * New compared to Step 3:
 *   - Every node keeps a LOG: a numbered list of commands like "PUT x 5".
 *   - A client sends a command to the LEADER, which appends it to its log.
 *   - The leader copies new log entries to the followers inside AppendEntries
 *     (heartbeats now carry data).
 *   - Once a MAJORITY of nodes has an entry, it is COMMITTED: it can never be lost.
 *   - Every node applies committed commands, in order, to its own key-value map.
 *     Same commands + same order = same data on every node.
 *   - Election safety: a node only votes for a candidate whose log is at least
 *     as up to date as its own, so a new leader always has every committed entry.
 *
 * The demo in main():
 *   1. Elect a leader, write some keys          -> all 3 nodes have the same data
 *   2. Crash the leader, write more keys         -> the 2 survivors still accept writes
 *   3. Restart the crashed node                  -> it catches up automatically
 *   4. Check that all 3 nodes are identical
 *
 * Run it with:   java Step4.java
 */
public class Step4 {

    enum Role { FOLLOWER, CANDIDATE, LEADER }

    static final int HEARTBEAT_MS = 50;

    // One entry in the log: the command, and the term in which the leader received it.
    record LogEntry(int term, String command) {
        @Override public String toString() { return command + " (term " + term + ")"; }
    }

    // What a follower answers to AppendEntries.
    record AppendResult(int term, boolean success) {}

    static class Node {
        final int id;
        Role role = Role.FOLLOWER;
        int currentTerm = 0;
        int votedFor = -1;
        int leaderId = -1;
        boolean alive = true;
        final List<Node> peers = new ArrayList<>();

        // ---- NEW: the log and the state machine ----
        // Log positions start at 1 (like in the Raft paper). Entry i is log.get(i - 1).
        final List<LogEntry> log = new ArrayList<>();
        int commitIndex = 0;                           // highest entry known to be committed
        int lastApplied = 0;                           // highest entry applied to the map
        final Map<String, String> store = new TreeMap<>();   // the actual key-value data

        // ---- NEW: leader-only bookkeeping, one value per follower ----
        final Map<Node, Integer> nextIndex = new HashMap<>();   // next entry to send to that follower
        final Map<Node, Integer> matchIndex = new HashMap<>();  // highest entry known to be on that follower

        private final ScheduledExecutorService timer = Executors.newScheduledThreadPool(2);
        private final Random random = new Random();
        private ScheduledFuture<?> electionTimeout;
        private ScheduledFuture<?> heartbeatTask;

        Node(int id) {
            this.id = id;
        }

        void start() {
            log("started as " + role);
            resetElectionTimer();
        }

        synchronized void resetElectionTimer() {
            if (electionTimeout != null) electionTimeout.cancel(false);
            int waitMs = 150 + random.nextInt(150);
            electionTimeout = timer.schedule(this::startElection, waitMs, TimeUnit.MILLISECONDS);
        }

        // Small helpers for the log.
        int lastLogIndex() { return log.size(); }
        int termAt(int index) { return index == 0 ? 0 : log.get(index - 1).term(); }

        // ======================= ELECTIONS =======================

        void startElection() {
            int electionTerm, myLastIndex, myLastTerm;
            synchronized (this) {
                if (!alive || role == Role.LEADER) return;
                currentTerm++;
                role = Role.CANDIDATE;
                votedFor = id;
                leaderId = -1;
                electionTerm = currentTerm;
                myLastIndex = lastLogIndex();
                myLastTerm = termAt(myLastIndex);
                log("no heartbeat from a leader -> became CANDIDATE");
                resetElectionTimer();
            }

            int votes = 1;
            for (Node peer : peers) {
                if (peer.handleRequestVote(electionTerm, id, myLastIndex, myLastTerm)) votes++;
            }

            int clusterSize = peers.size() + 1;
            synchronized (this) {
                if (alive && role == Role.CANDIDATE && currentTerm == electionTerm && votes > clusterSize / 2) {
                    becomeLeader(votes);
                }
            }
        }

        synchronized boolean handleRequestVote(int candidateTerm, int candidateId,
                                               int candidateLastIndex, int candidateLastTerm) {
            if (!alive) return false;
            if (candidateTerm > currentTerm) stepDown(candidateTerm);

            // NEW: is the candidate's log at least as up to date as mine?
            // Compare the term of the last entry first; if equal, the longer log wins.
            int myLastTerm = termAt(lastLogIndex());
            boolean logOk = candidateLastTerm > myLastTerm
                    || (candidateLastTerm == myLastTerm && candidateLastIndex >= lastLogIndex());

            boolean grant = candidateTerm == currentTerm
                    && (votedFor == -1 || votedFor == candidateId)
                    && logOk;
            if (grant) {
                votedFor = candidateId;
                resetElectionTimer();
            }
            log((grant ? "VOTED for node" : "refused vote for node") + candidateId
                    + (logOk ? "" : " (its log is behind mine)"));
            return grant;
        }

        // Must be called while holding the lock.
        private void becomeLeader(int votes) {
            role = Role.LEADER;
            leaderId = id;
            electionTimeout.cancel(false);
            // Start by assuming every follower is up to date; we'll step back if not.
            for (Node peer : peers) {
                nextIndex.put(peer, lastLogIndex() + 1);
                matchIndex.put(peer, 0);
            }
            log("*** became LEADER with " + votes + " votes ***");
            heartbeatTask = timer.scheduleAtFixedRate(this::sendAppendEntries, 0, HEARTBEAT_MS, TimeUnit.MILLISECONDS);
        }

        // ======================= CLIENT REQUESTS (new) =======================

        // A client wants to write. Only the leader accepts; returns false otherwise.
        synchronized boolean submit(String command) {
            if (!alive || role != Role.LEADER) return false;
            log.add(new LogEntry(currentTerm, command));
            log("received \"" + command + "\" -> stored at index " + lastLogIndex());
            return true;   // the next heartbeat will replicate it
        }

        // ======================= REPLICATION (new) =======================

        // Runs every HEARTBEAT_MS on the leader. Sends each follower the entries it is missing.
        void sendAppendEntries() {
            for (Node peer : peers) {
                int term, prevIndex, prevTerm, leaderCommit;
                List<LogEntry> entries;

                // 1. Build the message for this follower (under the lock).
                synchronized (this) {
                    if (!alive || role != Role.LEADER) return;
                    term = currentTerm;
                    int next = nextIndex.get(peer);
                    prevIndex = next - 1;                    // the entry just before the new ones
                    prevTerm = termAt(prevIndex);
                    entries = new ArrayList<>(log.subList(prevIndex, log.size()));   // may be empty = heartbeat
                    leaderCommit = commitIndex;
                }

                // 2. Send it (outside the lock).
                AppendResult reply = peer.handleAppendEntries(term, id, prevIndex, prevTerm, entries, leaderCommit);
                if (reply == null) continue;                 // follower is crashed

                // 3. Handle the answer (under the lock).
                synchronized (this) {
                    if (reply.term() > currentTerm) {
                        log("found a newer term " + reply.term() + " -> stepping down");
                        stepDown(reply.term());
                        return;
                    }
                    if (role != Role.LEADER || currentTerm != term) return;

                    if (reply.success()) {
                        int match = prevIndex + entries.size();
                        matchIndex.put(peer, match);
                        nextIndex.put(peer, match + 1);
                        advanceCommitIndex();
                    } else {
                        // The follower's log doesn't match at prevIndex: go back one entry and retry.
                        nextIndex.put(peer, Math.max(1, nextIndex.get(peer) - 1));
                    }
                }
            }
        }

        // Leader: an entry is committed once a MAJORITY of nodes has it.
        // Must be called while holding the lock.
        private void advanceCommitIndex() {
            int clusterSize = peers.size() + 1;
            for (int n = lastLogIndex(); n > commitIndex; n--) {
                // Raft rule: a leader only counts replicas for entries from its OWN term.
                if (termAt(n) != currentTerm) break;
                int copies = 1;   // the leader itself
                for (Node peer : peers) if (matchIndex.get(peer) >= n) copies++;
                if (copies > clusterSize / 2) {
                    commitIndex = n;
                    log("index " + n + " is on " + copies + "/" + clusterSize + " nodes -> COMMITTED");
                    applyCommitted();
                    break;
                }
            }
        }

        // Follower: receives entries (or an empty heartbeat) from the leader.
        synchronized AppendResult handleAppendEntries(int leaderTerm, int fromLeader,
                                                      int prevIndex, int prevTerm,
                                                      List<LogEntry> entries, int leaderCommit) {
            if (!alive) return null;
            if (leaderTerm < currentTerm) return new AppendResult(currentTerm, false);

            if (leaderTerm > currentTerm || role != Role.FOLLOWER) stepDown(leaderTerm);
            if (leaderId != fromLeader) {
                leaderId = fromLeader;
                log("following leader node" + fromLeader);
            }
            resetElectionTimer();

            // Consistency check: do I have the entry the leader thinks comes right before the new ones?
            if (prevIndex > lastLogIndex() || termAt(prevIndex) != prevTerm) {
                return new AppendResult(currentTerm, false);   // no -> leader will retry one step back
            }

            // Append the new entries. If I have a conflicting entry (same index, different term),
            // delete it and everything after it: the leader's log always wins.
            int index = prevIndex;
            for (LogEntry entry : entries) {
                index++;
                if (index <= lastLogIndex()) {
                    if (termAt(index) == entry.term()) continue;          // already have it
                    log.subList(index - 1, log.size()).clear();           // conflict: drop the rest
                }
                log.add(entry);
            }

            // Learn from the leader which entries are committed, and apply them.
            if (leaderCommit > commitIndex) {
                commitIndex = Math.min(leaderCommit, lastLogIndex());
                applyCommitted();
            }
            return new AppendResult(currentTerm, true);
        }

        // ======================= STATE MACHINE (new) =======================

        // Apply every committed but not yet applied command, in order.
        // Must be called while holding the lock.
        private void applyCommitted() {
            while (lastApplied < commitIndex) {
                lastApplied++;
                String[] parts = log.get(lastApplied - 1).command().split(" ");
                switch (parts[0]) {
                    case "PUT" -> store.put(parts[1], parts[2]);
                    case "DELETE" -> store.remove(parts[1]);
                }
                log("applied #" + lastApplied + " " + String.join(" ", parts) + " -> " + store);
            }
        }

        // Reads go to the leader. (Simplification: production Raft confirms it is still
        // the leader before answering a read, so it never returns stale data.)
        synchronized String get(String key) {
            return store.get(key);
        }

        // ======================= HELPERS =======================

        private void stepDown(int newTerm) {
            if (newTerm > currentTerm) {
                currentTerm = newTerm;
                votedFor = -1;
            }
            if (role == Role.LEADER && heartbeatTask != null) heartbeatTask.cancel(false);
            role = Role.FOLLOWER;
            resetElectionTimer();
        }

        synchronized void crash() {
            alive = false;
            if (electionTimeout != null) electionTimeout.cancel(false);
            if (heartbeatTask != null) heartbeatTask.cancel(false);
            log("!!! CRASHED !!!");
        }

        synchronized void restart() {
            // The log, currentTerm and votedFor survive the crash (real Raft keeps them on disk).
            // commitIndex, lastApplied and the map are rebuilt from the log.
            alive = true;
            role = Role.FOLLOWER;
            leaderId = -1;
            commitIndex = 0;
            lastApplied = 0;
            store.clear();
            log("restarted as FOLLOWER with " + lastLogIndex() + " log entries");
            resetElectionTimer();
        }

        void stop() {
            timer.shutdownNow();
        }

        void log(String msg) {
            System.out.printf("[node%d term=%d] %s%n", id, currentTerm, msg);
        }
    }

    // ======================= DEMO =======================

    static Node findLeader(Node[] nodes) {
        for (Node n : nodes) {
            synchronized (n) {
                if (n.alive && n.role == Role.LEADER) return n;
            }
        }
        return null;
    }

    // A tiny "client": keeps trying until a leader accepts the command.
    static void clientWrite(Node[] nodes, String command) throws InterruptedException {
        System.out.println("\nCLIENT: " + command);
        for (int attempt = 0; attempt < 50; attempt++) {
            Node leader = findLeader(nodes);
            if (leader != null && leader.submit(command)) return;
            Thread.sleep(50);   // no leader right now (election in progress): wait and retry
        }
        System.out.println("CLIENT: gave up, no leader available");
    }

    static void printState(Node[] nodes) {
        for (Node n : nodes) {
            synchronized (n) {
                System.out.printf("  node%d %-9s term=%d log=%d entries, commit=%d, data=%s%n",
                        n.id, n.alive ? n.role : "CRASHED", n.currentTerm, n.log.size(), n.commitIndex, n.store);
            }
        }
    }

    public static void main(String[] args) throws InterruptedException {
        Node[] nodes = { new Node(1), new Node(2), new Node(3) };
        for (Node n : nodes)
            for (Node other : nodes)
                if (other != n) n.peers.add(other);

        System.out.println("===== 1. Start the cluster and write some data =====");
        for (Node n : nodes) n.start();
        Thread.sleep(500);

        clientWrite(nodes, "PUT x 1");
        clientWrite(nodes, "PUT y 2");
        Thread.sleep(300);
        System.out.println("\nState after step 1:");
        printState(nodes);

        Node oldLeader = findLeader(nodes);
        System.out.println("\n===== 2. Crash the leader (node" + oldLeader.id + ") and keep writing =====");
        oldLeader.crash();
        Thread.sleep(600);   // give the others time to elect a new leader

        clientWrite(nodes, "PUT x 5");
        clientWrite(nodes, "DELETE y");
        Thread.sleep(300);
        System.out.println("\nState after step 2:");
        printState(nodes);

        System.out.println("\n===== 3. Restart node" + oldLeader.id + " =====");
        oldLeader.restart();
        Thread.sleep(600);

        System.out.println("\n===== 4. Final check =====");
        printState(nodes);
        Node leader = findLeader(nodes);
        if (leader != null) System.out.println("\nCLIENT: GET x -> " + leader.get("x"));

        boolean same = true;
        for (Node n : nodes) synchronized (n) { if (!n.store.equals(nodes[0].store)) same = false; }
        System.out.println(same ? "\nOK: all nodes have the same data." : "\nPROBLEM: nodes disagree!");

        for (Node n : nodes) n.stop();
    }
}
