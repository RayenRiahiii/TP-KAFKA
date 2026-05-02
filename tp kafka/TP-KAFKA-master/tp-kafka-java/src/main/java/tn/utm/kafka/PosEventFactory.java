package tn.utm.kafka;

import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Random;

public class PosEventFactory {
    private static final List<String> VILLES = List.of("Tunis", "Sousse", "Sfax", "Bizerte", "Gabes");
    private static final List<String> CATALOGUE = List.of(
            "pain", "lait", "fromage", "cafe", "sucre", "pates", "huile", "tomates", "yaourt", "eau"
    );

    private final Random random;

    public PosEventFactory() {
        this(new Random());
    }

    public PosEventFactory(Random random) {
        this.random = random;
    }

    public PosEvent nextEvent(String idCaisse) {
        TypeEvenement type = nextType();
        String ville = VILLES.get(random.nextInt(VILLES.size()));
        double montant = type == TypeEvenement.OUVERTURE ? 0.0 : roundTwoDecimals(5 + random.nextDouble() * 495);
        List<String> produits = type == TypeEvenement.OUVERTURE ? List.of() : randomProducts();

        return new PosEvent(type, idCaisse, ville, Instant.now(), montant, produits);
    }

    TypeEvenement nextType() {
        int roll = random.nextInt(100);
        if (roll < 70) {
            return TypeEvenement.VENTE;
        }
        if (roll < 80) {
            return TypeEvenement.RETOUR;
        }
        return TypeEvenement.OUVERTURE;
    }

    int nextDelayMillis() {
        return 100 + random.nextInt(401);
    }

    private List<String> randomProducts() {
        int count = 1 + random.nextInt(4);
        List<String> products = new ArrayList<>(count);
        for (int i = 0; i < count; i++) {
            products.add(CATALOGUE.get(random.nextInt(CATALOGUE.size())));
        }
        return products;
    }

    private static double roundTwoDecimals(double value) {
        return Math.round(value * 100.0) / 100.0;
    }
}
