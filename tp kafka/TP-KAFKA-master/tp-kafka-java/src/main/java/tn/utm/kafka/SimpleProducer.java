package tn.utm.kafka;

import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;

import java.util.List;
import java.util.Properties;
import java.util.Random;
import java.util.concurrent.Future;

public class SimpleProducer {
    private static final List<String> VILLES = List.of("Tunis", "Sousse", "Sfax", "Bizerte", "Gabes");

    public static void main(String[] args) throws Exception {
        String bootstrapServers = KafkaSettings.bootstrapServers(args);
        String topic = KafkaSettings.option(args, "--topic", KafkaSettings.VENTES_TOPIC);
        int count = KafkaSettings.intOption(args, "--count", 20);

        Properties props = KafkaSettings.reliableStringProducerProperties(bootstrapServers);
        Random random = new Random();

        try (KafkaProducer<String, String> producer = new KafkaProducer<>(props)) {
            for (int i = 1; i <= count; i++) {
                String clientId = "client-" + ((i % 3) + 1);
                String ville = VILLES.get(random.nextInt(VILLES.size()));
                int montant = 50 + random.nextInt(450);
                String value = "Vente #" + i + " - " + ville + " - " + montant + " DT";

                ProducerRecord<String, String> record = new ProducerRecord<>(topic, clientId, value);
                Future<RecordMetadata> future = producer.send(record);
                RecordMetadata metadata = future.get();

                System.out.printf(
                        "sent key=%s partition=%d offset=%d value=%s%n",
                        clientId,
                        metadata.partition(),
                        metadata.offset(),
                        value
                );
                Thread.sleep(300);
            }
        }
    }
}
