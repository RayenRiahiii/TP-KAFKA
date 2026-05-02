package tn.utm.kafka;

import org.apache.kafka.common.errors.SerializationException;
import org.apache.kafka.common.serialization.Deserializer;

public class CommandeDeserializer implements Deserializer<Commande> {
    @Override
    public Commande deserialize(String topic, byte[] data) {
        if (data == null || data.length == 0) {
            return null;
        }
        try {
            return KafkaSettings.objectMapper().readValue(data, Commande.class);
        } catch (Exception e) {
            throw new SerializationException("Could not deserialize Commande from topic " + topic, e);
        }
    }
}
