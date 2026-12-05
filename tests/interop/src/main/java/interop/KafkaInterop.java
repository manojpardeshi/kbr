package interop;

import java.io.InputStream;
import java.io.OutputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.time.Duration;
import java.util.Arrays;
import java.util.HashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.concurrent.TimeUnit;
import java.util.function.BiFunction;
import java.util.function.Consumer;

import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.header.Header;
import org.apache.kafka.common.header.internals.RecordHeader;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;

public final class KafkaInterop {
    private static final int RECORD_COUNT = 48;
    private static final int VALUE_BYTES = 49152;
    private static final int TIMEOUT_SECONDS = 30;
    private static final Duration TIMEOUT = Duration.ofSeconds(TIMEOUT_SECONDS);

    private KafkaInterop() {}

    public static void main(String[] args) throws Exception {
        String phase = args[0];
        String bootstrap = args[1];
        String topic = args[2];
        Path checkpoint = Path.of(args[3]);
        if (phase.equals("tls-scram")) {
            SecurityInterop.run(bootstrap, topic, checkpoint);
            return;
        }
        if (phase.startsWith("codec-")) {
            CompressionInterop.run(phase, bootstrap, topic);
            return;
        }
        if (phase.startsWith("crash-")) {
            CrashInterop.run(phase, bootstrap, new TopicPartition(topic, 0), checkpoint);
            return;
        }
        if (phase.startsWith("branch-")) {
            BranchInterop.run(phase, bootstrap, new TopicPartition(topic, 0), checkpoint);
            return;
        }
        if (phase.startsWith("groups-")) {
            BranchGroupInterop.run(phase, bootstrap, topic, checkpoint);
            return;
        }
        if (phase.startsWith("pit-")) {
            PitInterop.run(phase, bootstrap, new TopicPartition(topic, 0), checkpoint);
            return;
        }
        if (phase.startsWith("multi-") || phase.startsWith("partitions-")) {
            MultiInterop.run(phase, bootstrap, topic, checkpoint);
            return;
        }
        List<TopicPartition> partitions = List.of(new TopicPartition(topic, 0), new TopicPartition(topic, 1));
        switch (phase) {
            case "write" -> write(bootstrap, topic, checkpoint, partitions);
            case "verify" -> verify(bootstrap, topic, checkpoint, partitions);
            default -> throw new IllegalArgumentException("Unknown phase " + phase);
        }
    }

    private static void write(String bootstrap, String topic, Path checkpoint, List<TopicPartition> partitions)
            throws Exception {
        require(!Files.exists(checkpoint), "Checkpoint already exists at " + checkpoint);
        try (Admin admin = Admin.create(Map.of("bootstrap.servers", bootstrap))) {
            admin.createTopics(List.of(new NewTopic(topic, partitions.size(), (short) 1)))
                    .all().get(TIMEOUT_SECONDS, TimeUnit.SECONDS);
        }

        Properties expected = new Properties();
        expected.setProperty("topic", topic);
        try (KafkaProducer<String, byte[]> producer = producer(bootstrap)) {
            for (TopicPartition partition : partitions) {
                long offset = 0;
                while (offset < recordCount(partition)) {
                    offset = append(producer, partition, offset);
                }
                expected.setProperty("end." + partition.partition(), Long.toString(offset));
                System.out.printf("WRITE %s offsets [0,%d), %,d value bytes%n",
                        partition, offset, offset * VALUE_BYTES);
            }
        }
        try (OutputStream output = Files.newOutputStream(checkpoint, StandardOpenOption.CREATE_NEW,
                StandardOpenOption.WRITE)) {
            expected.store(output, "Kafka interoperability checkpoint");
        }
    }

    private static void verify(String bootstrap, String topic, Path checkpoint, List<TopicPartition> partitions)
            throws Exception {
        Properties expected = new Properties();
        try (InputStream input = Files.newInputStream(checkpoint)) {
            expected.load(input);
        }
        require(topic.equals(expected.getProperty("topic")), "Checkpoint topic differs from " + topic);
        Map<TopicPartition, Long> beginning = Map.of(partitions.get(0), 0L, partitions.get(1), 0L);
        Map<TopicPartition, Long> end = Map.of(
                partitions.get(0), checkpointEnd(expected, partitions.get(0)),
                partitions.get(1), checkpointEnd(expected, partitions.get(1)));

        try (KafkaConsumer<String, byte[]> consumer = consumer(bootstrap)) {
            consumer.assign(partitions);
            checkOffsets(consumer, partitions, beginning, end);
            consume(consumer, partitions, beginning, end);
        }
        for (TopicPartition partition : partitions) {
            System.out.printf("RECOVERED %s offsets [0,%d), verified keys, values and headers%n",
                    partition, end.get(partition));
        }

        Map<TopicPartition, Long> nextEnd;
        try (KafkaProducer<String, byte[]> producer = producer(bootstrap)) {
            nextEnd = Map.of(
                    partitions.get(0), append(producer, partitions.get(0), end.get(partitions.get(0))),
                    partitions.get(1), append(producer, partitions.get(1), end.get(partitions.get(1))));
        }
        try (KafkaConsumer<String, byte[]> consumer = consumer(bootstrap)) {
            consumer.assign(partitions);
            checkOffsets(consumer, partitions, beginning, nextEnd);
            consume(consumer, partitions, end, nextEnd);
        }
        for (TopicPartition partition : partitions) {
            System.out.printf("APPEND %s offset %d, new end %d%n",
                    partition, end.get(partition), nextEnd.get(partition));
        }
        System.out.println("PASS");
    }

    private static long recordCount(TopicPartition partition) {
        return RECORD_COUNT + partition.partition();
    }

    private static long checkpointEnd(Properties checkpoint, TopicPartition partition) {
        long offset = Long.parseLong(checkpoint.getProperty("end." + partition.partition()));
        require(offset == recordCount(partition), "Unexpected checkpoint offset for " + partition);
        return offset;
    }

    static KafkaProducer<String, byte[]> producer(String bootstrap) {
        return producer(bootstrap, false);
    }

    static KafkaProducer<String, byte[]> producer(String bootstrap, boolean idempotent) {
        return new KafkaProducer<>(Map.of(
                "bootstrap.servers", bootstrap,
                "acks", "all",
                "compression.type", "none",
                "enable.idempotence", idempotent,
                "linger.ms", 0,
                "max.block.ms", TIMEOUT.toMillis()), new StringSerializer(), new ByteArraySerializer());
    }

    private static KafkaConsumer<String, byte[]> consumer(String bootstrap) {
        return consumer(bootstrap, "read_uncommitted");
    }

    static KafkaConsumer<String, byte[]> consumer(String bootstrap, String isolationLevel) {
        return new KafkaConsumer<>(Map.of(
                "bootstrap.servers", bootstrap,
                "group.protocol", "classic",
                "enable.auto.commit", false,
                "auto.offset.reset", "none",
                "isolation.level", isolationLevel,
                "check.crcs", true), new StringDeserializer(), new ByteArrayDeserializer());
    }

    static long append(KafkaProducer<String, byte[]> producer, TopicPartition partition, long offset)
            throws Exception {
        RecordMetadata metadata = producer.send(record(partition, offset)).get(TIMEOUT_SECONDS, TimeUnit.SECONDS);
        checkAcknowledgment(metadata, partition, offset);
        return metadata.offset() + 1;
    }

    static ProducerRecord<String, byte[]> record(TopicPartition partition, long offset) {
        return new ProducerRecord<>(partition.topic(), partition.partition(),
                key(partition, offset), value(partition, offset), headers(partition, offset));
    }

    static void checkAcknowledgment(RecordMetadata metadata, TopicPartition partition, long offset) {
        require(metadata.topic().equals(partition.topic()) && metadata.partition() == partition.partition()
                        && metadata.offset() == offset,
                "Expected append to " + partition + " at " + offset + ", got " + metadata);
    }

    static void checkOffsets(KafkaConsumer<String, byte[]> consumer, List<TopicPartition> partitions,
                                     Map<TopicPartition, Long> beginning, Map<TopicPartition, Long> end) {
        Map<TopicPartition, Long> actualBeginning = consumer.beginningOffsets(partitions, TIMEOUT);
        Map<TopicPartition, Long> actualEnd = consumer.endOffsets(partitions, TIMEOUT);
        require(beginning.equals(actualBeginning), "Expected beginning " + beginning + ", got " + actualBeginning);
        require(end.equals(actualEnd), "Expected end " + end + ", got " + actualEnd);
    }

    private static void consume(KafkaConsumer<String, byte[]> consumer, List<TopicPartition> partitions,
                                Map<TopicPartition, Long> beginning, Map<TopicPartition, Long> end) {
        consume(consumer, partitions, beginning, end, record -> {});
    }

    static void consume(KafkaConsumer<String, byte[]> consumer, List<TopicPartition> partitions,
                        Map<TopicPartition, Long> beginning, Map<TopicPartition, Long> end,
                        Consumer<ConsumerRecord<String, byte[]>> check) {
        consumeExpected(consumer, partitions, beginning, end, KafkaInterop::record, check);
    }

    static void consumeExpected(KafkaConsumer<String, byte[]> consumer, List<TopicPartition> partitions,
                                Map<TopicPartition, Long> beginning, Map<TopicPartition, Long> end,
                                BiFunction<TopicPartition, Long, ProducerRecord<String, byte[]>> expected,
                                Consumer<ConsumerRecord<String, byte[]>> check) {
        Map<TopicPartition, Long> next = new HashMap<>(beginning);
        beginning.forEach(consumer::seek);
        long deadline = System.nanoTime() + TIMEOUT.toNanos();
        while (!next.equals(end) && System.nanoTime() < deadline) {
            ConsumerRecords<String, byte[]> records = consumer.poll(Duration.ofMillis(250));
            for (TopicPartition partition : partitions) {
                for (ConsumerRecord<String, byte[]> record : records.records(partition)) {
                    long offset = next.get(partition);
                    require(offset < end.get(partition), "Unexpected extra record at " + partition + "@" + offset);
                    checkRecord(record, partition, offset, expected.apply(partition, offset));
                    check.accept(record);
                    next.put(partition, offset + 1);
                }
            }
        }
        require(next.equals(end), "Timed out consuming records, expected next offsets " + end + ", got " + next);
    }

    private static void checkRecord(ConsumerRecord<String, byte[]> record, TopicPartition partition, long offset,
                                    ProducerRecord<String, byte[]> expected) {
        String id = partition + "@" + offset;
        require(record.offset() == offset, "Expected offset " + id + ", got " + record.offset());
        require(expected.timestamp() == null || expected.timestamp() == record.timestamp(), "Timestamp mismatch at " + id);
        require(expected.key().equals(record.key()), "Key mismatch at " + id);
        require(Arrays.equals(expected.value(), record.value()), "Value mismatch at " + id);
        Iterator<Header> actualHeaders = record.headers().iterator();
        for (Header expectedHeader : expected.headers()) {
            require(actualHeaders.hasNext(), "Missing header at " + id);
            Header actual = actualHeaders.next();
            require(expectedHeader.key().equals(actual.key()) && Arrays.equals(expectedHeader.value(), actual.value()),
                    "Header mismatch at " + id);
        }
        require(!actualHeaders.hasNext(), "Unexpected extra header at " + id);
    }

    private static String key(TopicPartition partition, long offset) {
        return "κ-" + partition.partition() + "-" + offset;
    }

    private static byte[] value(TopicPartition partition, long offset) {
        byte[] value = new byte[VALUE_BYTES];
        for (int i = 0; i < value.length; i++) {
            value[i] = (byte) (31 * i + 7 * offset + 13 * partition.partition());
        }
        return value;
    }

    private static List<Header> headers(TopicPartition partition, long offset) {
        return List.of(new RecordHeader("tag", new byte[] {(byte) partition.partition(), (byte) offset}),
                new RecordHeader("tag", new byte[] {0, (byte) 0xff}), new RecordHeader("nullable", null));
    }

    static void require(boolean condition, String detail) {
        if (!condition) {
            throw new AssertionError(detail);
        }
    }
}
