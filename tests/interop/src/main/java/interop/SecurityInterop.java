package interop;

import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;

import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.SaslAuthenticationException;
import org.apache.kafka.common.errors.SslAuthenticationException;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;

import static interop.KafkaInterop.require;

final class SecurityInterop {
    private static Map<String, Object> config(String bootstrap, Path ca, String password) throws Exception {
        return new HashMap<>(Map.of(
                "bootstrap.servers", bootstrap, "security.protocol", "SASL_SSL",
                "ssl.endpoint.identification.algorithm", "https",
                "ssl.truststore.type", "PEM", "ssl.truststore.certificates", Files.readString(ca),
                "sasl.mechanism", "SCRAM-SHA-256",
                "sasl.jaas.config", "org.apache.kafka.common.security.scram.ScramLoginModule required "
                                  + "username=\"client\" password=\"" + password + "\";",
                "request.timeout.ms", 5000, "default.api.timeout.ms", 10000));
    }

    static void run(String bootstrap, String topic, Path directory) throws Exception {
        Path trusted = directory.resolve("ca.pem");
        String password = System.getenv("KBR_TEST_SCRAM_PASSWORD");
        var properties = config(bootstrap, trusted, password);
        try (var admin = Admin.create(properties)) {
            admin.createTopics(List.of(new NewTopic(topic, 1, (short) 1))).all().get(15, TimeUnit.SECONDS);
        }
        properties.put("enable.idempotence", false);
        try (var producer = new KafkaProducer<>(properties, new StringSerializer(), new StringSerializer())) {
            var result = producer.send(new ProducerRecord<>(topic, 0, "java", "authenticated")).get(15, TimeUnit.SECONDS);
            require(result.offset() == 0 && result.partition() == 0, "Unexpected Java write offset");
        }
        properties.remove("enable.idempotence");
        properties.put("enable.auto.commit", false);
        var partition = new TopicPartition(topic, 0);
        try (var consumer = new KafkaConsumer<>(properties, new StringDeserializer(), new StringDeserializer())) {
            consumer.assign(List.of(partition));
            consumer.seek(partition, 0L);
            var deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(15);
            boolean read = false;
            while (!read && System.nanoTime() < deadline) {
                for (var record : consumer.poll(Duration.ofMillis(500))) {
                    require(record.offset() == 0 && "java".equals(record.key())
                            && "authenticated".equals(record.value()), "Unexpected Java fetch");
                    read = true;
                }
            }
            require(read, "Java timed out fetching the authenticated write");
        }

        rejected(config(bootstrap, trusted, "incorrect"), SaslAuthenticationException.class);
        rejected(config(bootstrap, directory.resolve("untrusted.pem"), password), SslAuthenticationException.class);
        String alias = "localhost" + bootstrap.substring(bootstrap.lastIndexOf(':'));
        rejected(config(alias, trusted, password), SslAuthenticationException.class);
        System.out.println("PASS Java SASL_SSL SCRAM-SHA-256 produce/fetch, wrong password, untrusted CA and hostname mismatch");
    }

    private static void rejected(Map<String, Object> config, Class<? extends Exception> expected) throws Exception {
        try (var admin = Admin.create(config)) {
            admin.listTopics().names().get(15, TimeUnit.SECONDS);
        } catch (ExecutionException failure) {
            if (!expected.isInstance(failure.getCause())) throw failure;
            return;
        }
        throw new AssertionError("Expected " + expected.getSimpleName() + " while listing topics");
    }
}
