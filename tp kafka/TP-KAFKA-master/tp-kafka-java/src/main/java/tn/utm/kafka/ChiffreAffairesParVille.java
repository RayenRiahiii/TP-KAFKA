package tn.utm.kafka;

import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.serialization.StringDeserializer;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Properties;
import java.util.concurrent.atomic.AtomicBoolean;

public class ChiffreAffairesParVille {
    public static void main(String[] args) {
        String bootstrapServers = KafkaSettings.bootstrapServers(args);
        String topic = KafkaSettings.option(args, "--topic", KafkaSettings.POS_EVENTS_TOPIC);
        String groupId = KafkaSettings.option(args, "--group", "ca-1");
        int maxRecords = KafkaSettings.intOption(args, "--max-records", -1);

        Properties props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(ConsumerConfig.GROUP_ID_CONFIG, groupId);
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);
        props.put(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, 200);

        AtomicBoolean running = new AtomicBoolean(true);
        Runtime.getRuntime().addShutdownHook(new Thread(() -> running.set(false)));
        RevenueAccumulator accumulator = new RevenueAccumulator();
        Instant nextPrint = Instant.now().plusSeconds(5);
        int processed = 0;

        try (KafkaConsumer<String, String> consumer = new KafkaConsumer<>(props)) {
            consumer.subscribe(List.of(topic));
            System.out.printf("ChiffreAffairesParVille started topic=%s group=%s%n", topic, groupId);

            while (running.get()) {
                ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(500));
                for (ConsumerRecord<String, String> record : records) {
                    try {
                        PosEvent event = KafkaSettings.objectMapper().readValue(record.value(), PosEvent.class);
                        accumulator.apply(event);
                    } catch (Exception e) {
                        System.err.printf("Invalid POS event at partition=%d offset=%d: %s%n",
                                record.partition(), record.offset(), e.getMessage());
                    }
                    processed++;
                }

                if (!records.isEmpty()) {
                    consumer.commitSync();
                }

                if (maxRecords >= 0 && processed >= maxRecords) {
                    running.set(false);
                }

                Instant now = Instant.now();
                if (!now.isBefore(nextPrint)) {
                    System.out.println("==== Chiffre d'affaires cumule ====");
                    System.out.print(accumulator.formatSnapshot());
                    nextPrint = now.plusSeconds(5);
                }
            }

            if (processed > 0) {
                System.out.println("==== Chiffre d'affaires final ====");
                System.out.print(accumulator.formatSnapshot());
            }
        }
    }
}
