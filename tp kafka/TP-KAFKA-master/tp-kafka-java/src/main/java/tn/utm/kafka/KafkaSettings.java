package tn.utm.kafka;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.serialization.StringSerializer;

import java.util.Locale;
import java.util.Properties;

public final class KafkaSettings {
    public static final String DEFAULT_BOOTSTRAP_SERVERS = "localhost:9092";
    public static final String VENTES_TOPIC = "ventes";
    public static final String COMMANDES_TOPIC = "commandes";
    public static final String POS_EVENTS_TOPIC = "pos-events";
    public static final String ALERTES_RETOURS_TOPIC = "alertes-retours";

    private static final ObjectMapper OBJECT_MAPPER = createObjectMapper();

    private KafkaSettings() {
    }

    public static ObjectMapper objectMapper() {
        return OBJECT_MAPPER;
    }

    public static String bootstrapServers(String[] args) {
        String fromArgs = option(args, "--bootstrap", null);
        if (fromArgs != null && !fromArgs.isBlank()) {
            return fromArgs;
        }

        String fromEnv = System.getenv("KAFKA_BOOTSTRAP_SERVERS");
        if (fromEnv != null && !fromEnv.isBlank()) {
            return fromEnv;
        }

        return DEFAULT_BOOTSTRAP_SERVERS;
    }

    public static String option(String[] args, String name, String defaultValue) {
        for (int i = 0; i < args.length; i++) {
            String arg = args[i];
            if (arg.equals(name) && i + 1 < args.length) {
                return args[i + 1];
            }
            String prefix = name + "=";
            if (arg.startsWith(prefix)) {
                return arg.substring(prefix.length());
            }
        }
        return defaultValue;
    }

    public static int intOption(String[] args, String name, int defaultValue) {
        String value = option(args, name, null);
        return value == null ? defaultValue : Integer.parseInt(value);
    }

    public static Properties reliableStringProducerProperties(String bootstrapServers) {
        Properties props = new Properties();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.ACKS_CONFIG, "all");
        props.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, true);
        props.put(ProducerConfig.LINGER_MS_CONFIG, 10);
        props.put(ProducerConfig.RETRIES_CONFIG, Integer.MAX_VALUE);
        props.put(ProducerConfig.DELIVERY_TIMEOUT_MS_CONFIG, 120_000);
        return props;
    }

    public static String normalizeTopic(String value) {
        return value.toLowerCase(Locale.ROOT).trim();
    }

    private static ObjectMapper createObjectMapper() {
        ObjectMapper mapper = new ObjectMapper();
        mapper.registerModule(new JavaTimeModule());
        mapper.disable(SerializationFeature.WRITE_DATES_AS_TIMESTAMPS);
        return mapper;
    }
}
