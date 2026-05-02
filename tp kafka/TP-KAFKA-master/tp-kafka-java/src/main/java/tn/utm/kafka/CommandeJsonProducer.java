package tn.utm.kafka;

import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;

import java.time.Instant;
import java.util.List;
import java.util.Properties;
import java.util.concurrent.Future;

public class CommandeJsonProducer {
    public static void main(String[] args) throws Exception {
        String bootstrapServers = KafkaSettings.bootstrapServers(args);
        String topic = KafkaSettings.option(args, "--topic", KafkaSettings.COMMANDES_TOPIC);
        int count = KafkaSettings.intOption(args, "--count", 10);
        Properties props = KafkaSettings.reliableStringProducerProperties(bootstrapServers);

        try (KafkaProducer<String, String> producer = new KafkaProducer<>(props)) {
            for (int i = 1; i <= count; i++) {
                Commande commande = sampleCommande(i);
                String json = KafkaSettings.objectMapper().writeValueAsString(commande);
                Future<RecordMetadata> future = producer.send(new ProducerRecord<>(topic, commande.getId(), json));
                RecordMetadata metadata = future.get();

                System.out.printf(
                        "sent commande=%s partition=%d offset=%d%n",
                        commande.getId(),
                        metadata.partition(),
                        metadata.offset()
                );
            }
        }
    }

    static Commande sampleCommande(int index) {
        List<String> articles = switch (index % 3) {
            case 0 -> List.of("pain", "lait", "fromage");
            case 1 -> List.of("cafe", "sucre");
            default -> List.of("pates", "huile", "tomates");
        };
        return new Commande("cmd-" + index, Instant.now(), articles, 20.0 + index * 7.5);
    }
}
