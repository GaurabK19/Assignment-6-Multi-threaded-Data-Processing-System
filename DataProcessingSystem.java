import java.io.BufferedWriter;
import java.io.FileWriter;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.LocalDateTime;
import java.util.Random;
import java.util.concurrent.*;
import java.util.concurrent.locks.Lock;
import java.util.concurrent.locks.ReentrantLock;
import java.util.logging.FileHandler;
import java.util.logging.Level;
import java.util.logging.Logger;
import java.util.logging.SimpleFormatter;

public class DataProcessingSystem {

    // --- Task model ---
    static class Task {
        final int id;
        final String payload;
        final boolean poison;

        Task(int id, String payload) {
            this.id = id;
            this.payload = payload;
            this.poison = false;
        }

        private Task(boolean poison) {
            this.id = -1;
            this.payload = "";
            this.poison = poison;
        }

        static Task poisonPill() { return new Task(true); }
    }

    // --- Result writer guarded by a lock ---
    static class ResultWriter implements AutoCloseable {
        private final BufferedWriter writer;
        private final Lock lock = new ReentrantLock();

        ResultWriter(Path outPath) throws IOException {
            this.writer = new BufferedWriter(new FileWriter(outPath.toFile(), false));
        }

        public void writeLine(String line) throws IOException {
            lock.lock();
            try {
                writer.write(line);
                writer.newLine();
                writer.flush();
            } finally {
                lock.unlock();
            }
        }

        @Override
        public void close() throws IOException {
            lock.lock();
            try {
                writer.flush();
                writer.close();
            } finally {
                lock.unlock();
            }
        }
    }

    // --- Worker runnable ---
    static class Worker implements Runnable {
        private final int workerId;
        private final BlockingQueue<Task> queue;
        private final ResultWriter resultWriter;
        private final Logger logger;
        private final Random rng = new Random();

        Worker(int workerId, BlockingQueue<Task> queue, ResultWriter writer, Logger logger) {
            this.workerId = workerId;
            this.queue = queue;
            this.resultWriter = writer;
            this.logger = logger;
        }

        @Override
        public void run() {
            logger.info(() -> String.format("Worker-%d START at %s", workerId, LocalDateTime.now()));
            try {
                while (true) {
                    Task task = queue.take(); // blocking
                    if (task.poison) {
                        logger.info(() -> String.format("Worker-%d received poison pill, exiting.", workerId));
                        break;
                    }
                    try {
                        // Simulate work
                        Thread.sleep(100 + rng.nextInt(400));

                        // "Process": reverse payload and uppercase
                        String processed = new StringBuilder(task.payload).reverse().toString().toUpperCase();
                        String line = String.format(
                                "%s | worker=%d | task=%d | input=\"%s\" | output=\"%s\"",
                                LocalDateTime.now(), workerId, task.id, task.payload, processed
                        );

                        resultWriter.writeLine(line);
                        logger.info(() -> String.format("Worker-%d completed task %d", workerId, task.id));

                    } catch (InterruptedException ie) {
                        Thread.currentThread().interrupt();
                        logger.log(Level.WARNING, String.format("Worker-%d interrupted.", workerId), ie);
                        break; // exit on interrupt
                    } catch (IOException ioe) {
                        logger.log(Level.SEVERE, String.format("Worker-%d I/O error on task %d", workerId, task.id), ioe);
                        // continue processing other tasks
                    } catch (Exception ex) {
                        logger.log(Level.SEVERE, String.format("Worker-%d unexpected error on task %d", workerId, task.id), ex);
                    }
                }
            } finally {
                logger.info(() -> String.format("Worker-%d STOP at %s", workerId, LocalDateTime.now()));
            }
        }
    }

    public static void main(String[] args) {
        final int NUM_TASKS = 40;
        final int NUM_WORKERS = Math.max(2, Runtime.getRuntime().availableProcessors() / 2);

        Path outFile = Path.of("java_results.txt");
        Path logFile = Path.of("java_run.log");

        Logger logger = Logger.getLogger("DataProcessingSystem");
        try {
            // configure logger to file
            FileHandler fh = new FileHandler(logFile.toString(), false);
            fh.setFormatter(new SimpleFormatter());
            logger.addHandler(fh);
            logger.setUseParentHandlers(true);
        } catch (IOException ioe) {
            System.err.println("Failed to configure file logger: " + ioe.getMessage());
        }

        BlockingQueue<Task> queue = new LinkedBlockingQueue<>();
        ExecutorService pool = Executors.newFixedThreadPool(NUM_WORKERS);

        ResultWriter writer = null;
        try {
            // OPEN writer and keep it open until after workers finish
            writer = new ResultWriter(outFile);

            // Enqueue tasks
            for (int i = 0; i < NUM_TASKS; i++) {
                queue.add(new Task(i, "payload-" + i));
            }

            // Start workers
            for (int w = 0; w < NUM_WORKERS; w++) {
                pool.submit(new Worker(w, queue, writer, logger));
            }

            // After enqueuing tasks, push poison pills for each worker
            for (int w = 0; w < NUM_WORKERS; w++) {
                queue.add(Task.poisonPill());
            }

            // Wait for all workers to finish
            pool.shutdown();
            if (!pool.awaitTermination(30, TimeUnit.SECONDS)) {
                logger.warning("Forcing shutdownNow() after timeout.");
                pool.shutdownNow();
            }

        } catch (IOException ioe) {
            logger.log(Level.SEVERE, "Failed to open results file.", ioe);
        } catch (InterruptedException e) {
            pool.shutdownNow();
            Thread.currentThread().interrupt();
        } finally {
            // Close writer AFTER workers are done
            if (writer != null) {
                try { writer.close(); } catch (IOException ignore) {}
            }
        }

        // Quick verification
        try {
            long lines = Files.exists(outFile) ? Files.lines(outFile).count() : 0;
            logger.info("Run complete. Lines in results file: " + lines);
            System.out.println("Run complete. Results written to " + outFile.toAbsolutePath());
            System.out.println("Log written to " + logFile.toAbsolutePath());
        } catch (IOException e) {
            System.err.println("Verification failed: " + e.getMessage());
        }
    }
}