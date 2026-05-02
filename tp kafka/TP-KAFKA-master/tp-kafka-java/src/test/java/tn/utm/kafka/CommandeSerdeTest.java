package tn.utm.kafka;

import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;

class CommandeSerdeTest {
    @Test
    void serializesAndDeserializesCommande() {
        Commande original = new Commande(
                "cmd-test",
                Instant.parse("2026-04-30T12:00:00Z"),
                List.of("pain", "lait"),
                42.5
        );

        byte[] bytes = new CommandeSerializer().serialize("commandes", original);
        Commande decoded = new CommandeDeserializer().deserialize("commandes", bytes);

        assertEquals(original, decoded);
    }
}
