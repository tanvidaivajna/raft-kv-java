import java.util.Random;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;

/**
 * STEP 1: Three nodes, each with a random election timer.
 *
 * No network, no voting yet. We only want to SEE the core idea:
 * every node starts as a FOLLOWER, waits a random amount of time,
 * and whoever's timer runs out first becomes a CANDIDATE.
 *
 * Run it with:   java Step1.java
 */
public class Step1 {

    // A node is always in exactly one of these three roles.
    enum Role { FOLLOWER, CANDIDATE, LEADER }

    static class Node {
        final int id;
        Role role = Role.FOLLOWER;   // everyone starts as a follower
        int currentTerm = 0;         // the "election number", only ever goes up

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

        // Pick a random wait between 150 and 300 ms (the range the Raft paper suggests).
        // Randomness is what stops all nodes from timing out at the same moment.
        void resetElectionTimer() {
            if (electionTimeout != null) electionTimeout.cancel(false);
            int waitMs = 150 + random.nextInt(150);
            electionTimeout = timer.schedule(this::onElectionTimeout, waitMs, TimeUnit.MILLISECONDS);
        }

        // Called when we haven't heard from a leader in time.
        synchronized void onElectionTimeout() {
            currentTerm++;
            role = Role.CANDIDATE;
            log("timed out -> became CANDIDATE");
            // STEP 2 will add: vote for myself and ask the other nodes for votes.
            resetElectionTimer();   // for now, just keep timing out to watch the behaviour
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
        for (Node n : nodes) n.start();

        Thread.sleep(1000);   // let it run for one second
        for (Node n : nodes) n.stop();
    }
}