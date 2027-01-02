// A read-process-write program on the unchanged Java client: two processors in one consumer
// group copy numbered records from one topic to another, and commit their positions in the
// same transaction as the copies. The processors and the broker are killed with SIGKILL, at
// each step and at random, and whatever comes back carries on. A committed reader must end
// with every record once, in order in its partition. A scenario that fails keeps the logs of
// its processes, with times from the same clock, under target/crash-logs.
//
// Run by ci/java-client-test.sh with the broker's binary. The same class is the processor,
// started again as a process of its own.
import static java.nio.charset.StandardCharsets.UTF_8;

import java.io.File;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Random;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.ListConsumerGroupOffsetsOptions;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.KafkaException;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.InvalidProducerEpochException;
import org.apache.kafka.common.errors.ProducerFencedException;
import org.apache.kafka.common.errors.TimeoutException;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;

public class ReadProcessWrite {
    static final String INPUT = "input";
    static final String OUTPUT = "output";
    static final String GROUP = "copiers";
    static final int PARTITIONS = 3;
    /** The exit status of a process ended by SIGKILL. */
    static final int KILLED = 137;
    /** How much of each log a failed scenario prints. The kept file has all of it. */
    static final int PRINTED = 150;
    /** What the processors log, to stderr. */
    static final String LOGGING = """
        appender.err.type = Console
        appender.err.name = err
        appender.err.target = SYSTEM_ERR
        appender.err.layout.type = PatternLayout
        appender.err.layout.pattern = %d{yyyy-MM-dd'T'HH:mm:ss.SSS'Z'}{UTC} %p %c{1}: %m%n
        rootLogger.level = info
        rootLogger.appenderRef.err.ref = err
        logger.consumer.name = org.apache.kafka.clients.consumer.internals
        logger.consumer.level = debug
        logger.transaction.name = org.apache.kafka.clients.producer.internals.TransactionManager
        logger.transaction.level = debug
        """;

    public static void main(String[] args) throws Exception {
        if (args[0].equals("processor")) {
            new Processor(args).run();
        } else {
            theCheckNoticesWhatIsWrong();
            scenarios(args[0]);
            System.out.println("the Java client's read-process-write copies every record once");
        }
    }

    /** One processor. It dies, or kills the broker, the n-th time it reaches a step. */
    static class Processor {
        final String address;
        final String name;
        final Path stop;
        final String dieAt;
        final String killBrokerAt;
        final long broker;
        final Map<String, Integer> reached = new HashMap<>();

        /** processor ADDRESS NAME STOP-FILE DIE-AT KILL-BROKER-AT BROKER-PID */
        Processor(String[] args) {
            address = args[1];
            name = args[2];
            stop = Path.of(args[3]);
            dieAt = args[4];
            killBrokerAt = args[5];
            broker = Long.parseLong(args[6]);
        }

        void step(String step) throws Exception {
            String now = step + ":" + reached.merge(step, 1, Integer::sum);
            if (now.equals(killBrokerAt)) {
                ProcessHandle.of(broker).ifPresent(ProcessHandle::destroyForcibly);
            }
            if (now.equals(dieAt)) {
                // SIGKILL, which Java lets a process send to any process but itself.
                new ProcessBuilder("kill", "-9", Long.toString(ProcessHandle.current().pid())).start().waitFor();
            }
        }

        void run() throws Exception {
            Properties p = client(address);
            p.put("transactional.id", "copier-" + name);
            // So that the broker's log says which processor asked.
            p.put("client.id", "copier-" + name);
            p.put("transaction.timeout.ms", "10000");
            Properties c = client(address);
            c.put("group.id", GROUP);
            c.put("client.id", "copier-" + name);
            // There is always a position, so having to look one up is a failure.
            c.put("auto.offset.reset", "none");
            c.put("enable.auto.commit", "false");
            c.put("isolation.level", "read_committed");
            c.put("max.poll.records", "4");
            c.put("session.timeout.ms", "6000");
            c.put("heartbeat.interval.ms", "200");
            try (var producer = new KafkaProducer<>(p, new StringSerializer(), new StringSerializer());
                    var consumer = new KafkaConsumer<>(c, new StringDeserializer(), new StringDeserializer())) {
                // This aborts what the processor of this name left open before it was killed.
                producer.initTransactions();
                consumer.subscribe(List.of(INPUT));
                while (!Files.exists(stop)) {
                    ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(200));
                    if (!records.isEmpty()) {
                        step("Read");
                        copy(producer, consumer, records);
                    }
                }
            }
        }

        /** One transaction: the copies of a batch and the positions after it. */
        void copy(KafkaProducer<String, String> producer, KafkaConsumer<String, String> consumer,
                ConsumerRecords<String, String> records) throws Exception {
            try {
                producer.beginTransaction();
                records.forEach(r ->
                    producer.send(new ProducerRecord<>(OUTPUT, r.partition(), r.key(), r.value())));
                producer.flush();
                step("Produced");
                Map<TopicPartition, OffsetAndMetadata> positions = new HashMap<>();
                for (TopicPartition tp : records.partitions()) {
                    var read = records.records(tp);
                    positions.put(tp, new OffsetAndMetadata(read.get(read.size() - 1).offset() + 1));
                }
                producer.sendOffsetsToTransaction(positions, consumer.groupMetadata());
                step("OffsetsSent");
                while (true) {
                    try {
                        producer.commitTransaction();
                        break;
                    } catch (TimeoutException e) {
                        System.err.println(Instant.now() + " commit again: " + e.getMessage());
                    }
                }
                step("Committed");
            } catch (ProducerFencedException | InvalidProducerEpochException e) {
                // A rebalance, a restart or a lost answer must never end a producer.
                throw e;
            } catch (KafkaException e) {
                System.err.println(Instant.now() + " aborting: " + e);
                producer.abortTransaction();
                // Back to where the group is. Where the batch began is not good enough: its
                // partition may have gone to the other processor and come back, further on.
                consumer.committed(consumer.assignment())
                    .forEach((tp, at) -> consumer.seek(tp, at.offset()));
            }
        }
    }

    static Properties client(String address) {
        Properties p = new Properties();
        p.put("bootstrap.servers", address);
        p.put("enable.metrics.push", "false");
        return p;
    }

    /** A broker and two processors over one data directory. */
    static class Pipeline implements AutoCloseable {
        final String binary;
        final Path dir;
        final String address;
        final Process[] processors = new Process[2];
        Process broker;
        int brokerKills;
        int processorKills;
        final String name;
        boolean passed;

        Pipeline(String binary, String name) throws Exception {
            this.binary = binary;
            this.name = name;
            dir = Files.createTempDirectory("kascada-copy");
            Files.writeString(dir.resolve("log4j2.properties"), LOGGING);
            try (var socket = new ServerSocket(0)) {
                address = "127.0.0.1:" + socket.getLocalPort();
            }
        }

        void startBroker() throws Exception {
            var command = new ProcessBuilder(binary, "serve", "--data-dir", dir.resolve("data").toString(),
                    "--listener", address + "=" + address);
            command.environment().put("RUST_LOG", "kascada=debug");
            // Colour codes would split the words that are looked for.
            command.environment().put("NO_COLOR", "1");
            broker = command
                .redirectOutput(ProcessBuilder.Redirect.appendTo(dir.resolve("broker.log").toFile()))
                .redirectErrorStream(true)
                .start();
            String[] parts = address.split(":");
            long deadline = System.currentTimeMillis() + 30_000;
            while (true) {
                try (var socket = new Socket(parts[0], Integer.parseInt(parts[1]))) {
                    return;
                } catch (java.io.IOException e) {
                    if (System.currentTimeMillis() > deadline || !broker.isAlive()) {
                        throw new AssertionError("no broker", e);
                    }
                    Thread.sleep(20);
                }
            }
        }

        void startProcessor(int n, String dieAt, String killBrokerAt) throws Exception {
            processors[n] = new ProcessBuilder(
                    System.getProperty("java.home") + "/bin/java", "-Xmx96m", "-XX:TieredStopAtLevel=1",
                    "-Dlog4j2.configurationFile=" + dir.resolve("log4j2.properties"),
                    "-cp", System.getProperty("java.class.path"), "ReadProcessWrite",
                    "processor", address, Integer.toString(n), dir.resolve("stop").toString(),
                    dieAt, killBrokerAt, Long.toString(broker.pid()))
                .redirectOutput(ProcessBuilder.Redirect.appendTo(dir.resolve("processor-" + n + ".log").toFile()))
                .redirectErrorStream(true)
                .start();
        }

        /** Keep every log, and print the end of each. */
        void keep() throws Exception {
            String target = System.getenv().getOrDefault("CARGO_TARGET_DIR", "target");
            Path kept = Files.createDirectories(Path.of(target, "crash-logs", "java-" + name));
            var printed = new StringBuilder();
            try (var logs = Files.newDirectoryStream(dir, "*.log")) {
                for (Path log : logs) {
                    Files.copy(log, kept.resolve(log.getFileName()), StandardCopyOption.REPLACE_EXISTING);
                    List<String> lines = new String(Files.readAllBytes(log), UTF_8).lines().toList();
                    printed.append("\n==== ").append(name).append(": ").append(log.getFileName()).append('\n');
                    int start = Math.max(0, lines.size() - PRINTED);
                    // A position that went back is worth seeing however long ago it was.
                    lines.subList(0, start).stream().filter(line -> line.contains("lowered=true"))
                        .forEach(line -> printed.append(line).append('\n'));
                    lines.subList(start, lines.size()).forEach(line -> printed.append(line).append('\n'));
                }
            }
            System.out.println(printed.append("\nthe whole logs are in ").append(kept));
        }

        /** Restart whatever was killed. A process that ends in any other way is a failure. */
        void revive() throws Exception {
            if (!broker.isAlive()) {
                check(broker.exitValue() == KILLED, "the broker failed");
                brokerKills++;
                startBroker();
            }
            for (int n = 0; n < processors.length; n++) {
                if (!processors[n].isAlive()) {
                    check(processors[n].exitValue() == KILLED, "processor " + n + " failed");
                    processorKills++;
                    startProcessor(n, "-", "-");
                }
            }
        }

        /** The records the group's positions are past, or -1 while the broker cannot say. */
        long done(Admin admin) throws Exception {
            try {
                return admin.listConsumerGroupOffsets(GROUP,
                        new ListConsumerGroupOffsetsOptions().requireStable(true).timeoutMs(500))
                    .partitionsToOffsetAndMetadata().get().values().stream()
                    .filter(o -> o != null).mapToLong(OffsetAndMetadata::offset).sum();
            } catch (ExecutionException e) {
                return -1;
            }
        }

        void runUntil(Admin admin, long records) throws Exception {
            long deadline = System.currentTimeMillis() + 120_000;
            while (done(admin) < records) {
                check(System.currentTimeMillis() < deadline, "stuck");
                revive();
                Thread.sleep(20);
            }
        }

        /** Stop the processors, which leaves no transaction open, and check the output. */
        void finish(int records) throws Exception {
            Files.createFile(dir.resolve("stop"));
            for (int n = 0; n < processors.length; n++) {
                check(processors[n].waitFor(120, TimeUnit.SECONDS) && processors[n].exitValue() == 0,
                    "processor " + n + " did not stop");
            }
            String error = compare(read(), records);
            check(error == null, error);
            // A position that goes back means records are read again, and by chance the
            // output can still be right.
            check(!Files.readString(dir.resolve("broker.log")).contains("lowered=true"),
                "a transaction wrote a position lower than the one stored");
        }

        /** The values of each output partition, as a committed reader sees them. */
        List<List<String>> read() {
            Properties c = client(address);
            c.put("isolation.level", "read_committed");
            List<TopicPartition> partitions = new ArrayList<>();
            List<List<String>> values = new ArrayList<>();
            for (int n = 0; n < PARTITIONS; n++) {
                partitions.add(new TopicPartition(OUTPUT, n));
                values.add(new ArrayList<>());
            }
            try (var consumer = new KafkaConsumer<>(c, new StringDeserializer(), new StringDeserializer())) {
                consumer.assign(partitions);
                consumer.seekToBeginning(partitions);
                Map<TopicPartition, Long> ends = consumer.endOffsets(partitions);
                long deadline = System.currentTimeMillis() + 30_000;
                while (partitions.stream().anyMatch(tp -> consumer.position(tp) < ends.get(tp))) {
                    check(System.currentTimeMillis() < deadline, "did not reach the end: " + values);
                    consumer.poll(Duration.ofMillis(100))
                        .forEach(r -> values.get(r.partition()).add(r.value()));
                }
            }
            return values;
        }

        @Override
        public void close() throws Exception {
            for (Process p : processors) {
                if (p != null) {
                    p.destroyForcibly().waitFor();
                }
            }
            broker.destroyForcibly().waitFor();
            if (!passed) {
                keep();
            }
            try (var files = Files.walk(dir)) {
                files.sorted(java.util.Comparator.reverseOrder()).map(Path::toFile).forEach(File::delete);
            }
        }
    }

    /** Create the topics and write numbered records to the input, in turn to each partition. */
    static void prepare(Admin admin, String address, int records) throws Exception {
        admin.createTopics(List.of(new NewTopic(INPUT, PARTITIONS, (short) 1),
            new NewTopic(OUTPUT, PARTITIONS, (short) 1))).all().get();
        try (var producer = new KafkaProducer<>(client(address), new StringSerializer(), new StringSerializer())) {
            for (int n = 0; n < records; n++) {
                producer.send(new ProducerRecord<>(INPUT, n % PARTITIONS, null, Integer.toString(n)));
            }
        }
        // The group starts with a position on every partition, so that a processor never
        // has one to look up. See KAS-103.
        Map<TopicPartition, OffsetAndMetadata> start = new HashMap<>();
        for (int n = 0; n < PARTITIONS; n++) {
            start.put(new TopicPartition(INPUT, n), new OffsetAndMetadata(0));
        }
        admin.alterConsumerGroupOffsets(GROUP, start).all().get();
    }

    /** Kill a processor, or the broker, the n-th time a processor reaches a step. */
    static void killedAt(String binary, String dieAt, String killBrokerAt) throws Exception {
        int records = 48;
        String name = (dieAt.equals("-") ? "broker-at-" + killBrokerAt : "processor-at-" + dieAt).replace(':', '-');
        try (var pipeline = new Pipeline(binary, name); var admin = Admin.create(client(pipeline.address))) {
            pipeline.startBroker();
            prepare(admin, pipeline.address, records);
            // Both are told, as one of them may copy too little to reach the step.
            for (int n = 0; n < 2; n++) {
                pipeline.startProcessor(n, dieAt, killBrokerAt);
            }
            pipeline.runUntil(admin, records);
            pipeline.revive();
            boolean wanted = !dieAt.equals("-");
            check((pipeline.processorKills > 0) == wanted, "no processor reached " + dieAt);
            wanted = !killBrokerAt.equals("-");
            check((pipeline.brokerKills > 0) == wanted, "no processor reached " + killBrokerAt);
            pipeline.finish(records);
            pipeline.passed = true;
        }
        System.out.println("killed at " + (dieAt.equals("-") ? "broker " + killBrokerAt : "processor " + dieAt));
    }

    static void killedAtRandom(String binary) throws Exception {
        int records = 600;
        String given = System.getenv("KASCADA_TEST_SEED");
        long seed = given == null ? System.nanoTime() : Long.parseLong(given);
        System.out.println("repeat with KASCADA_TEST_SEED=" + seed);
        var random = new Random(seed);
        try (var pipeline = new Pipeline(binary, "random"); var admin = Admin.create(client(pipeline.address))) {
            pipeline.startBroker();
            prepare(admin, pipeline.address, records);
            for (int n = 0; n < 2; n++) {
                pipeline.startProcessor(n, "-", "-");
            }
            for (int kill = 0; kill < 10; kill++) {
                long until = System.currentTimeMillis() + random.nextInt(3_000);
                while (System.currentTimeMillis() < until) {
                    pipeline.revive();
                    Thread.sleep(5);
                }
                // The broker, then a processor, then any, so that both are killed in every run.
                int which = kill < 2 ? kill : random.nextInt(3);
                Process victim = which == 0 ? pipeline.broker : pipeline.processors[which - 1];
                victim.destroyForcibly().waitFor();
                pipeline.revive();
            }
            System.out.println("seed " + seed + ": " + pipeline.brokerKills + " broker and "
                + pipeline.processorKills + " processor kills");
            pipeline.runUntil(admin, records);
            pipeline.finish(records);
            pipeline.passed = true;
        }
    }

    interface Scenario {
        void run() throws Exception;
    }

    /** Run them a few at a time, each with a broker of its own. */
    static void scenarios(String binary) throws Exception {
        List<Scenario> all = new ArrayList<>();
        all.add(() -> killedAtRandom(binary));
        for (String step : List.of("Read:3", "Produced:3", "OffsetsSent:3", "Committed:3")) {
            all.add(() -> killedAt(binary, step, "-"));
            all.add(() -> killedAt(binary, "-", step));
        }
        var pool = Executors.newFixedThreadPool(3);
        List<Future<?>> running = new ArrayList<>();
        for (Scenario scenario : all) {
            running.add(pool.submit(() -> {
                scenario.run();
                return null;
            }));
        }
        // Every one is waited for, also after a failure: a scenario that is interrupted
        // cannot stop its processes and remove its folder.
        ExecutionException failed = null;
        for (Future<?> one : running) {
            try {
                one.get();
            } catch (ExecutionException e) {
                if (failed == null) {
                    failed = e;
                } else {
                    failed.addSuppressed(e);
                }
            }
        }
        pool.shutdown();
        if (failed != null) {
            throw failed;
        }
    }

    static void check(boolean holds, String otherwise) {
        if (!holds) {
            throw new AssertionError(otherwise);
        }
    }

    /** Every number below records once, in order, in its partition, and nothing else. */
    static String compare(List<List<String>> partitions, int records) {
        for (int partition = 0; partition < partitions.size(); partition++) {
            List<String> expected = new ArrayList<>();
            for (int n = partition; n < records; n += partitions.size()) {
                expected.add(Integer.toString(n));
            }
            if (!partitions.get(partition).equals(expected)) {
                return "partition " + partition + ": expected " + expected + ", read " + partitions.get(partition);
            }
        }
        return null;
    }

    static void theCheckNoticesWhatIsWrong() {
        check(compare(copy(), 9) == null, "the right output was refused");
        var lost = copy();
        lost.get(1).remove(1);
        var lostLast = copy();
        lostLast.get(2).remove(2);
        var twice = copy();
        twice.get(0).add(1, "0");
        var reordered = copy();
        java.util.Collections.swap(reordered.get(2), 0, 1);
        for (var bad : List.of(lost, lostLast, twice, reordered)) {
            check(compare(bad, 9) != null, "not noticed: " + bad);
        }
    }

    static List<List<String>> copy() {
        List<List<String>> out = new ArrayList<>();
        for (var partition : List.of(List.of("0", "3", "6"), List.of("1", "4", "7"), List.of("2", "5", "8"))) {
            out.add(new ArrayList<>(partition));
        }
        return out;
    }
}
