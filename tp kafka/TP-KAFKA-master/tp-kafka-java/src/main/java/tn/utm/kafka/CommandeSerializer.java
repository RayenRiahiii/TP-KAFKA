package tn.utm.kafka;

import org.apache.kafka.common.errors.SerializationException;
import org.apache.kafka.common.serialization.Serializer;

public class CommandeSerializer implements Serializer<Commande> {
    @Override
    public byte[] serialize(String topic, Commande data) {
        if (data == null) {
            return null;
        }
        try {
            return KafkaSettings.objectMapper().writeValueAsBytes(data);
        } catch (Exception e) {
            throw new SerializationException("Could not serialize Commande for topic " + topic, e);
        }
    }
}
