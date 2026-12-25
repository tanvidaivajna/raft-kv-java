import java.util.ArrayList;
import java.util.List;
import java.util.Random;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;

/**
 * STEP 2: Voting.
 *
 * New compared to Step 1:
 *   - votedFor:            who this node voted for in the current term
 *   - peers:               the other nodes (for now just Java objects, later: network)
 *   - handleRequestVote(): what a node does when someone asks for its vote
 *   - becomeLeader():      a candidate with a MAJORITY of votes becomes LEADER
 *
 * Still missing (Step 3): the leader doesn't send heartbeats yet,
 * so the others will eventually time out and start a new election.
 *
 * Run it with:   java Step2.java
 */
public class Step2 {

    enum Role { FOLLOWER, CANDIDATE, LEADER }

    static class Node {
        final int id;
        Role role = Role.FOLLOWER;
        int currentTerm = 0;
        int votedFor = -1;                            // -1 = hasn't voted in this term
        final List<Node> peers = new ArrayList<>();   // everyone except me

        private final ScheduledExecutorService timer = Executors.newSingleThreadScheduledExecutor();
        private final Random random = new Random();
        private ScheduledFuture<?> electionTimeout;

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

        // ---------- I am a CANDIDATE asking for votes ----------
        void startElection() {
            int electionTerm;

            // 1. Become a candidate and vote for myself.
            synchronized (this) {
                if (role == Role.LEADER) return;
                currentTerm++;
                role = Role.CANDIDATE;
                votedFor = id;
                electionTerm = currentTerm;
                log("timed out -> became CANDIDATE, asking for votes");
                resetElectionTimer();   // if this election fails, try again later
            }

            // 2. Ask every peer for its vote.
            //    (Done OUTSIDE the synchronized block, so two nodes asking each other
            //     at the same time can't lock each other up = deadlock.)
            int votes = 1;   // my own vote
            for (Node peer : peers) {
                if (peer.handleRequestVote(electionTerm, id)) votes++;
            }

            // 3. Did I win? A majority means MORE than half of ALL nodes.
            int clusterSize = peers.size() + 1;
            synchronized (this) {
                // Only count the result if nothing changed while we were asking
                // (e.g. someone with a higher term made us a follower again).
                if (role == Role.CANDIDATE && currentTerm == electionTerm && votes > clusterSize / 2) {
                    becomeLeader(votes);
                }
            }
        }

        // ---------- Someone else asks ME for my vote ----------
        synchronized boolean handleRequestVote(int candidateTerm, int candidateId) {
            // Rule 1: if the candidate's term is newer than mine, update and step down to follower.
            if (candidateTerm > currentTerm) {
                currentTerm = candidateTerm;
                role = Role.FOLLOWER;
                votedFor = -1;
            }

            // Rule 2: only one vote per term. Grant it if the term matches
            //         and I haven't voted for someone else already.
            boolean grant = candidateTerm == currentTerm
                    && (votedFor == -1 || votedFor == candidateId);

            if (grant) {
                votedFor = candidateId;
                resetElectionTimer();   // someone is running an election, so give them time
            }
            log((grant ? "VOTED for node" : "refused vote for node") + candidateId);
            return grant;
        }

        // Must be called while holding the lock.
        private void becomeLeader(int votes) {
            role = Role.LEADER;
            electionTimeout.cancel(false);   // leaders don't run elections
            log("*** became LEADER with " + votes + " votes ***");
            // STEP 3 will add: send heartbeats so the followers stay quiet.
        }

        void stop() {
            timer.shutdownNow();
        }

        void log(String msg) {
            System.out.printf("[node%d term=%d] %s%n", id, currentTerm, msg);
        }
    }

    public static void main(String[] args) throws InterruptedException {
        Node[] nodes = { new Node(1), new Node(2), new Node(3) };

        // Tell every node who its peers are.
        for (Node n : nodes)
            for (Node other : nodes)
                if (other != n) n.peers.add(other);

        for (Node n : nodes) n.start();

        Thread.sleep(1500);
        for (Node n : nodes) n.stop();
    }
}