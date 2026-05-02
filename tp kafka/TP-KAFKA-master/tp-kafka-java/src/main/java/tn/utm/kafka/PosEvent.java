package tn.utm.kafka;

import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;

public class PosEvent {
    private TypeEvenement type;
    private String idCaisse;
    private String ville;
    private Instant timestamp;
    private double montant;
    private List<String> produits;

    public PosEvent() {
        this.produits = new ArrayList<>();
    }

    public PosEvent(TypeEvenement type, String idCaisse, String ville, Instant timestamp, double montant, List<String> produits) {
        this.type = type;
        this.idCaisse = idCaisse;
        this.ville = ville;
        this.timestamp = timestamp;
        this.montant = montant;
        this.produits = new ArrayList<>(produits);
    }

    public TypeEvenement getType() {
        return type;
    }

    public void setType(TypeEvenement type) {
        this.type = type;
    }

    public String getIdCaisse() {
        return idCaisse;
    }

    public void setIdCaisse(String idCaisse) {
        this.idCaisse = idCaisse;
    }

    public String getVille() {
        return ville;
    }

    public void setVille(String ville) {
        this.ville = ville;
    }

    public Instant getTimestamp() {
        return timestamp;
    }

    public void setTimestamp(Instant timestamp) {
        this.timestamp = timestamp;
    }

    public double getMontant() {
        return montant;
    }

    public void setMontant(double montant) {
        this.montant = montant;
    }

    public List<String> getProduits() {
        return produits;
    }

    public void setProduits(List<String> produits) {
        this.produits = new ArrayList<>(produits);
    }

    @Override
    public String toString() {
        return "PosEvent{" +
                "type=" + type +
                ", idCaisse='" + idCaisse + '\'' +
                ", ville='" + ville + '\'' +
                ", timestamp=" + timestamp +
                ", montant=" + montant +
                ", produits=" + produits +
                '}';
    }

    @Override
    public boolean equals(Object other) {
        if (this == other) {
            return true;
        }
        if (!(other instanceof PosEvent posEvent)) {
            return false;
        }
        return Double.compare(posEvent.montant, montant) == 0
                && type == posEvent.type
                && Objects.equals(idCaisse, posEvent.idCaisse)
                && Objects.equals(ville, posEvent.ville)
                && Objects.equals(timestamp, posEvent.timestamp)
                && Objects.equals(produits, posEvent.produits);
    }

    @Override
    public int hashCode() {
        return Objects.hash(type, idCaisse, ville, timestamp, montant, produits);
    }
}
