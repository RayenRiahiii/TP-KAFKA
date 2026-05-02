package tn.utm.kafka;

import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.NewTopic;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.concurrent.ExecutionException;

public class TopicInitializer {
    public static void main(String[] args) throws Exception {
        String bootstrapServers = KafkaSettings.bootstrapServers(args);
        createRequiredTopics(bootstrapServers);
    }

    public static void createRequiredTopics(String bootstrapServers) throws Exception {
        Properties props = new Properties();
        props.put(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);

        try (AdminClient admin = AdminClient.create(props)) {
            Set<String> existingTopics = admin.listTopics().names().get();
            List<NewTopic> missingTopics = new ArrayList<>();

            addIfMissing(missingTopics, existingTopics, new NewTopic(KafkaSettings.VENTES_TOPIC, 3, (short) 1));
            addIfMissing(missingTopics, existingTopics, new NewTopic(KafkaSettings.COMMANDES_TOPIC, 3, (short) 1));
            addIfMissing(missingTopics, existingTopics, new NewTopic(KafkaSettings.POS_EVENTS_TOPIC, 4, (short) 1));
            addIfMissing(missingTopics, existingTopics, new NewTopic(KafkaSettings.ALERTES_RETOURS_TOPIC, 1, (short) 1));
            addIfMissing(missingTopics, existingTopics, new NewTopic("logs-application", 4, (short) 1));
            addIfMissing(missingTopics, existingTopics, new NewTopic("stress-test", 6, (short) 1));
            addIfMissing(
                    missingTopics,
                    existingTopics,
                    new NewTopic("etat-utilisateurs", 3, (short) 1)
                            .configs(Map.of("cleanup.policy", "compact"))
            );

            if (missingTopics.isEmpty()) {
                System.out.println("All required topics already exist on " + bootstrapServers);
                return;
            }

            try {
                admin.createTopics(missingTopics).all().get();
                for (NewTopic topic : missingTopics) {
                    System.out.printf("Created topic %s with %d partition(s)%n", topic.name(), topic.numPartitions());
                }
            } catch (ExecutionException e) {
                throw new IllegalStateException("Could not create Kafka topics. Is the broker running?", e.getCause());
            }
        }
    }

    private static void addIfMissing(List<NewTopic> topics, Set<String> existingTopics, NewTopic topic) {
        if (!existingTopics.contains(topic.name())) {
            topics.add(topic);
        }
    }
}
