package tn.utm.kafka;

import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringDeserializer;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Properties;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicBoolean;

public class DetecteurAnomalies {
    private static final double RETOUR_ANORMAL_MINIMUM = 200.0;

    public static void main(String[] args) {
        String bootstrapServers = KafkaSettings.bootstrapServers(args);
        String inputTopic = KafkaSettings.option(args, "--input-topic", KafkaSettings.POS_EVENTS_TOPIC);
        String alertTopic = KafkaSettings.option(args, "--alert-topic", KafkaSettings.ALERTES_RETOURS_TOPIC);
        String groupId = KafkaSettings.option(args, "--group", "alerte-1");
        int maxRecords = KafkaSettings.intOption(args, "--max-records", -1);

        Properties consumerProps = new Properties();
        consumerProps.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        consumerProps.put(ConsumerConfig.GROUP_ID_CONFIG, groupId);
        consumerProps.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        consumerProps.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        consumerProps.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        consumerProps.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);

        Properties producerProps = KafkaSettings.reliableStringProducerProperties(bootstrapServers);
        AtomicBoolean running = new AtomicBoolean(true);
        Runtime.getRuntime().addShutdownHook(new Thread(() -> running.set(false)));

        try (
                KafkaConsumer<String, String> consumer = new KafkaConsumer<>(consumerProps);
                KafkaProducer<String, String> producer = new KafkaProducer<>(producerProps)
        ) {
            consumer.subscribe(List.of(inputTopic));
            System.out.printf("DetecteurAnomalies started input=%s alerts=%s group=%s%n", inputTopic, alertTopic, groupId);
            int processed = 0;

            while (running.get()) {
                ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(500));
                List<Future<?>> pendingAlerts = new ArrayList<>();

                for (ConsumerRecord<String, String> record : records) {
                    try {
                        PosEvent event = KafkaSettings.objectMapper().readValue(record.value(), PosEvent.class);
                        if (event.getType() == TypeEvenement.RETOUR && event.getMontant() > RETOUR_ANORMAL_MINIMUM) {
                            AlerteRetour alerte = AlerteRetour.from(event, record.partition(), record.offset());
                            String json = KafkaSettings.objectMapper().writeValueAsString(alerte);
                            pendingAlerts.add(producer.send(new ProducerRecord<>(alertTopic, event.getVille(), json)));
                            System.out.printf(
                                    "ALERTE retour anormal ville=%s caisse=%s montant=%.2f source=%d/%d%n",
                                    event.getVille(),
                                    event.getIdCaisse(),
                                    event.getMontant(),
                                    record.partition(),
                                    record.offset()
                            );
                        }
                    } catch (Exception e) {
                        System.err.printf("Invalid POS event at partition=%d offset=%d: %s%n",
                                record.partition(), record.offset(), e.getMessage());
                    }
                    processed++;
                }

                for (Future<?> alert : pendingAlerts) {
                    alert.get();
                }

                if (!records.isEmpty()) {
                    producer.flush();
                    consumer.commitSync();
                }

                if (maxRecords >= 0 && processed >= maxRecords) {
                    running.set(false);
                }
            }
        } catch (Exception e) {
            throw new IllegalStateException("Anomaly detector stopped after a processing failure", e);
        }
    }
}
