package tn.utm.kafka;

import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;

public class Commande {
    private String id;
    private Instant date;
    private List<String> articles;
    private double total;

    public Commande() {
        this.articles = new ArrayList<>();
    }

    public Commande(String id, Instant date, List<String> articles, double total) {
        this.id = id;
        this.date = date;
        this.articles = new ArrayList<>(articles);
        this.total = total;
    }

    public String getId() {
        return id;
    }

    public void setId(String id) {
        this.id = id;
    }

    public Instant getDate() {
        return date;
    }

    public void setDate(Instant date) {
        this.date = date;
    }

    public List<String> getArticles() {
        return articles;
    }

    public void setArticles(List<String> articles) {
        this.articles = new ArrayList<>(articles);
    }

    public double getTotal() {
        return total;
    }

    public void setTotal(double total) {
        this.total = total;
    }

    @Override
    public String toString() {
        return "Commande{" +
                "id='" + id + '\'' +
                ", date=" + date +
                ", articles=" + articles +
                ", total=" + total +
                '}';
    }

    @Override
    public boolean equals(Object other) {
        if (this == other) {
            return true;
        }
        if (!(other instanceof Commande commande)) {
            return false;
        }
        return Double.compare(commande.total, total) == 0
                && Objects.equals(id, commande.id)
                && Objects.equals(date, commande.date)
                && Objects.equals(articles, commande.articles);
    }

    @Override
    public int hashCode() {
        return Objects.hash(id, date, articles, total);
    }
}
