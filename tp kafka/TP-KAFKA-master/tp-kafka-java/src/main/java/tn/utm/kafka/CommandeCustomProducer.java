package tn.utm.kafka;

import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringSerializer;

import java.util.Properties;

public class CommandeCustomProducer {
    public static void main(String[] args) throws Exception {
        String bootstrapServers = KafkaSettings.bootstrapServers(args);
        String topic = KafkaSettings.option(args, "--topic", KafkaSettings.COMMANDES_TOPIC);
        int count = KafkaSettings.intOption(args, "--count", 10);

        Properties props = KafkaSettings.reliableStringProducerProperties(bootstrapServers);
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, CommandeSerializer.class.getName());

        try (KafkaProducer<String, Commande> producer = new KafkaProducer<>(props)) {
            for (int i = 1; i <= count; i++) {
                Commande commande = CommandeJsonProducer.sampleCommande(i);
                producer.send(new ProducerRecord<>(topic, commande.getId(), commande), (metadata, error) -> {
                    if (error != null) {
                        System.err.println("send failed: " + error.getMessage());
                    } else {
                        System.out.printf(
                                "sent commande=%s partition=%d offset=%d%n",
                                commande.getId(),
                                metadata.partition(),
                                metadata.offset()
                        );
                    }
                }).get();
            }
        }
    }
}
