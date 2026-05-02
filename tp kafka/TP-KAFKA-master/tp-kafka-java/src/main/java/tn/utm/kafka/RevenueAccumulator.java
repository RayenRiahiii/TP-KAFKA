package tn.utm.kafka;

import java.util.LinkedHashMap;
import java.util.Map;

public class RevenueAccumulator {
    private final Map<String, Double> totalsByCity = new LinkedHashMap<>();

    public void apply(PosEvent event) {
        if (event.getType() == TypeEvenement.VENTE) {
            add(event.getVille(), event.getMontant());
        } else if (event.getType() == TypeEvenement.RETOUR) {
            add(event.getVille(), -event.getMontant());
        }
    }

    public Map<String, Double> snapshot() {
        return Map.copyOf(totalsByCity);
    }

    public String formatSnapshot() {
        if (totalsByCity.isEmpty()) {
            return "No sales processed yet.";
        }

        StringBuilder builder = new StringBuilder();
        totalsByCity.forEach((ville, total) ->
                builder.append(String.format("%-10s : %.2f DT%n", ville, total))
        );
        return builder.toString();
    }

    private void add(String ville, double amount) {
        totalsByCity.merge(ville, amount, Double::sum);
    }
}
