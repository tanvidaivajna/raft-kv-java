import java.util.ArrayList;
import java.util.List;
import java.util.Random;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;

/**
 * STEP 3 + 4: Heartbeats and leader failure.
 *
 * New compared to Step 2:
 *   - The LEADER sends a heartbeat to every follower every 50 ms.
 *     (In Raft this is an empty AppendEntries message.)
 *   - handleAppendEntries(): a follower that hears from a leader resets its
 *     election timer, so it does NOT start a new election.
 *   - crash() / restart(): we simulate a node dying and coming back.
 *
 * The demo in main():
 *   1. Start 3 nodes and wait  -> one stable leader, no more elections
 *   2. Crash the leader         -> the other two elect a new leader (higher term)
 *   3. Restart the old leader   -> it rejoins as a FOLLOWER of the new leader
 *
 * Run it with:   java Step3.java
 */
public class Step3 {

    enum Role { FOLLOWER, CANDIDATE, LEADER }

    static final int HEARTBEAT_MS = 50;   // must be much shorter than the election timeout

    static class Node {
        final int id;
        Role role = Role.FOLLOWER;
        int currentTerm = 0;
        int votedFor = -1;
        int leaderId = -1;                            // who I think the leader is
        boolean alive = true;                         // false = crashed
        final List<Node> peers = new ArrayList<>();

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

        // ======================= ELECTIONS (same as Step 2) =======================

        void startElection() {
            int electionTerm;
            synchronized (this) {
                if (!alive || role == Role.LEADER) return;
                currentTerm++;
                role = Role.CANDIDATE;
                votedFor = id;
                leaderId = -1;
                electionTerm = currentTerm;
                log("no heartbeat from a leader -> became CANDIDATE");
                resetElectionTimer();
            }

            int votes = 1;
            for (Node peer : peers) {
                if (peer.handleRequestVote(electionTerm, id)) votes++;
            }

            int clusterSize = peers.size() + 1;
            synchronized (this) {
                if (alive && role == Role.CANDIDATE && currentTerm == electionTerm && votes > clusterSize / 2) {
                    becomeLeader(votes);
                }
            }
        }

        synchronized boolean handleRequestVote(int candidateTerm, int candidateId) {
            if (!alive) return false;   // a crashed node can't answer

            if (candidateTerm > currentTerm) stepDown(candidateTerm);

            boolean grant = candidateTerm == currentTerm
                    && (votedFor == -1 || votedFor == candidateId);
            if (grant) {
                votedFor = candidateId;
                resetElectionTimer();
            }
            log((grant ? "VOTED for node" : "refused vote for node") + candidateId);
            return grant;
        }

        // ======================= HEARTBEATS (new) =======================

        // Must be called while holding the lock.
        private void becomeLeader(int votes) {
            role = Role.LEADER;
            leaderId = id;
            electionTimeout.cancel(false);
            log("*** became LEADER with " + votes + " votes ***");

            // Start sending heartbeats right away, then every HEARTBEAT_MS.
            heartbeatTask = timer.scheduleAtFixedRate(this::sendHeartbeats, 0, HEARTBEAT_MS, TimeUnit.MILLISECONDS);
        }

        void sendHeartbeats() {
            int term;
            synchronized (this) {
                if (!alive || role != Role.LEADER) return;
                term = currentTerm;
            }
            // Outside the lock, same reason as in startElection (no deadlocks).
            for (Node peer : peers) {
                int replyTerm = peer.handleAppendEntries(term, id);
                // If a follower knows a NEWER term, I am an outdated leader: step down.
                synchronized (this) {
                    if (replyTerm > currentTerm) {
                        log("found a newer term " + replyTerm + " -> stepping down");
                        stepDown(replyTerm);
                        return;
                    }
                }
            }
        }

        // A follower receives a heartbeat. Returns my current term so the leader can check it.
        synchronized int handleAppendEntries(int leaderTerm, int fromLeader) {
            if (!alive) return -1;               // crashed, no answer

            if (leaderTerm < currentTerm) {
                return currentTerm;              // old leader from a past term: ignore it
            }
            if (leaderTerm > currentTerm || role != Role.FOLLOWER) {
                stepDown(leaderTerm);
            }
            if (leaderId != fromLeader) {
                leaderId = fromLeader;
                log("following leader node" + fromLeader);
            }
            resetElectionTimer();                // the leader is alive, so stay quiet
            return currentTerm;
        }

        // Become a follower (called when we see a higher term or a valid leader).
        // Must be called while holding the lock.
        private void stepDown(int newTerm) {
            if (newTerm > currentTerm) {
                currentTerm = newTerm;
                votedFor = -1;
            }
            if (role == Role.LEADER && heartbeatTask != null) heartbeatTask.cancel(false);
            role = Role.FOLLOWER;
            resetElectionTimer();
        }

        // ======================= FAILURE SIMULATION (new) =======================

        synchronized void crash() {
            alive = false;
            if (electionTimeout != null) electionTimeout.cancel(false);
            if (heartbeatTask != null) heartbeatTask.cancel(false);
            log("!!! CRASHED !!!");
        }

        synchronized void restart() {
            // currentTerm and votedFor survive a crash (real Raft writes them to disk).
            alive = true;
            role = Role.FOLLOWER;
            leaderId = -1;
            log("restarted as FOLLOWER");
            resetElectionTimer();
        }

        void stop() {
            timer.shutdownNow();
        }

        void log(String msg) {
            System.out.printf("[node%d term=%d] %s%n", id, currentTerm, msg);
        }
    }

    static Node findLeader(Node[] nodes) {
        for (Node n : nodes) {
            synchronized (n) {
                if (n.alive && n.role == Role.LEADER) return n;
            }
        }
        return null;
    }

    public static void main(String[] args) throws InterruptedException {
        Node[] nodes = { new Node(1), new Node(2), new Node(3) };
        for (Node n : nodes)
            for (Node other : nodes)
                if (other != n) n.peers.add(other);

        System.out.println("===== 1. Starting cluster =====");
        for (Node n : nodes) n.start();
        Thread.sleep(1000);   // plenty of time: if heartbeats work, there is only ONE election

        Node oldLeader = findLeader(nodes);
        if (oldLeader == null) {
            System.out.println("No leader elected, something is wrong.");
        } else {
            System.out.println("\n===== 2. Crashing the leader (node" + oldLeader.id + ") =====");
            oldLeader.crash();
            Thread.sleep(1000);

            System.out.println("\n===== 3. Restarting node" + oldLeader.id + " =====");
            oldLeader.restart();
            Thread.sleep(1000);
        }

        System.out.println("\n===== Final state =====");
        for (Node n : nodes) {
            synchronized (n) {
                System.out.printf("node%d: %s, term=%d%n", n.id, n.role, n.currentTerm);
            }
        }
        for (Node n : nodes) n.stop();
    }
}