package tn.utm.kafka;

import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;

import java.util.Properties;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicBoolean;

public class SimulateurCaisse {
    public static void main(String[] args) throws Exception {
        String bootstrapServers = KafkaSettings.bootstrapServers(args);
        String topic = KafkaSettings.option(args, "--topic", KafkaSettings.POS_EVENTS_TOPIC);
        String idCaisse = KafkaSettings.option(args, "--caisse", defaultCaisseId());
        int maxEvents = KafkaSettings.intOption(args, "--count", -1);
        PosEventFactory eventFactory = new PosEventFactory();
        Properties props = KafkaSettings.reliableStringProducerProperties(bootstrapServers);

        AtomicBoolean running = new AtomicBoolean(true);
        Runtime.getRuntime().addShutdownHook(new Thread(() -> running.set(false)));

        try (KafkaProducer<String, String> producer = new KafkaProducer<>(props)) {
            System.out.printf("SimulateurCaisse started id=%s topic=%s bootstrap=%s%n", idCaisse, topic, bootstrapServers);
            int sent = 0;

            while (running.get()) {
                PosEvent event = eventFactory.nextEvent(idCaisse);
                String json = KafkaSettings.objectMapper().writeValueAsString(event);
                ProducerRecord<String, String> record = new ProducerRecord<>(topic, event.getVille(), json);

                producer.send(record, (metadata, error) -> {
                    if (error != null) {
                        System.err.println("send failed: " + error.getMessage());
                    } else {
                        System.out.printf(
                                "event=%s ville=%s montant=%.2f partition=%d offset=%d%n",
                                event.getType(),
                                event.getVille(),
                                event.getMontant(),
                                metadata.partition(),
                                metadata.offset()
                        );
                    }
                });

                sent++;
                if (maxEvents >= 0 && sent >= maxEvents) {
                    running.set(false);
                    break;
                }

                Thread.sleep(eventFactory.nextDelayMillis());
            }

            producer.flush();
        }
    }

    private static String defaultCaisseId() {
        return "CAISSE-" + UUID.randomUUID().toString().substring(0, 8).toUpperCase();
    }
}
