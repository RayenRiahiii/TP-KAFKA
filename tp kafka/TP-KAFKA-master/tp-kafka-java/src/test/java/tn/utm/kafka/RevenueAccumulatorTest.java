package tn.utm.kafka;

import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;

class RevenueAccumulatorTest {
    @Test
    void salesIncreaseRevenueAndReturnsDecreaseIt() {
        RevenueAccumulator accumulator = new RevenueAccumulator();
        accumulator.apply(new PosEvent(TypeEvenement.VENTE, "caisse-1", "Tunis", Instant.now(), 300.0, List.of("pain")));
        accumulator.apply(new PosEvent(TypeEvenement.RETOUR, "caisse-1", "Tunis", Instant.now(), 80.0, List.of("pain")));
        accumulator.apply(new PosEvent(TypeEvenement.OUVERTURE, "caisse-1", "Tunis", Instant.now(), 0.0, List.of()));

        assertEquals(220.0, accumulator.snapshot().get("Tunis"));
    }
}
