package tn.utm.kafka;

import org.junit.jupiter.api.Test;

import java.util.Random;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

class PosEventFactoryTest {
    @Test
    void generatedDelayStaysInsideTpRange() {
        PosEventFactory factory = new PosEventFactory(new Random(123));

        for (int i = 0; i < 1000; i++) {
            int delay = factory.nextDelayMillis();
            assertTrue(delay >= 100 && delay <= 500);
        }
    }

    @Test
    void generatedTypeUsesExpectedWeightsInOrder() {
        assertEquals(TypeEvenement.VENTE, new PosEventFactory(new FixedRandom(0)).nextType());
        assertEquals(TypeEvenement.RETOUR, new PosEventFactory(new FixedRandom(70)).nextType());
        assertEquals(TypeEvenement.OUVERTURE, new PosEventFactory(new FixedRandom(80)).nextType());
    }

    private static final class FixedRandom extends Random {
        private final int value;

        private FixedRandom(int value) {
            this.value = value;
        }

        @Override
        public int nextInt(int bound) {
            return value;
        }
    }
}
