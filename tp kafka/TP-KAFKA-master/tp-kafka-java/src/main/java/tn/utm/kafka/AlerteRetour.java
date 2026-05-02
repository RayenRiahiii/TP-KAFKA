package tn.utm.kafka;

import java.time.Instant;
import java.util.UUID;

public class AlerteRetour {
    private String id;
    private String idCaisse;
    private String ville;
    private Instant timestampEvenement;
    private Instant timestampDetection;
    private double montant;
    private int sourcePartition;
    private long sourceOffset;

    public AlerteRetour() {
    }

    public AlerteRetour(
            String id,
            String idCaisse,
            String ville,
            Instant timestampEvenement,
            Instant timestampDetection,
            double montant,
            int sourcePartition,
            long sourceOffset
    ) {
        this.id = id;
        this.idCaisse = idCaisse;
        this.ville = ville;
        this.timestampEvenement = timestampEvenement;
        this.timestampDetection = timestampDetection;
        this.montant = montant;
        this.sourcePartition = sourcePartition;
        this.sourceOffset = sourceOffset;
    }

    public static AlerteRetour from(PosEvent event, int partition, long offset) {
        return new AlerteRetour(
                UUID.randomUUID().toString(),
                event.getIdCaisse(),
                event.getVille(),
                event.getTimestamp(),
                Instant.now(),
                event.getMontant(),
                partition,
                offset
        );
    }

    public String getId() {
        return id;
    }

    public void setId(String id) {
        this.id = id;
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

    public Instant getTimestampEvenement() {
        return timestampEvenement;
    }

    public void setTimestampEvenement(Instant timestampEvenement) {
        this.timestampEvenement = timestampEvenement;
    }

    public Instant getTimestampDetection() {
        return timestampDetection;
    }

    public void setTimestampDetection(Instant timestampDetection) {
        this.timestampDetection = timestampDetection;
    }

    public double getMontant() {
        return montant;
    }

    public void setMontant(double montant) {
        this.montant = montant;
    }

    public int getSourcePartition() {
        return sourcePartition;
    }

    public void setSourcePartition(int sourcePartition) {
        this.sourcePartition = sourcePartition;
    }

    public long getSourceOffset() {
        return sourceOffset;
    }

    public void setSourceOffset(long sourceOffset) {
        this.sourceOffset = sourceOffset;
    }
}
