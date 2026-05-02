# TP Kafka Java

Projet Maven pour les parties 4 et 6 du TP Apache Kafka. Le code couvre :

- Producer et consumer simples sur le topic `ventes`
- Serialisation JSON d'une `Commande`
- Serializer/deserializer Kafka custom pour `Commande`
- Mini-projet `pos-events` avec simulateur de caisses, calcul du chiffre d'affaires et detection des retours anormaux

## Prerequis

- Java 17 ou plus
- Maven 3.8 ou plus
- Kafka demarre en local sur `localhost:9092`

Sur cette machine, Java est present mais `mvn` n'est pas sur le PATH. J'ai donc verifie le projet avec un Maven local telecharge dans `..\.tools\apache-maven-3.9.11`. Tu peux soit installer Maven globalement, soit remplacer `mvn` par :

```powershell
..\.tools\apache-maven-3.9.11\bin\mvn.cmd
```

## Installation Kafka locale

Option Windows sans modifier `C:\kafka` :

```powershell
cd tp-kafka-java
.\scripts\setup-kafka.ps1
.\scripts\start-kafka.ps1
```

Arret propre :

```powershell
.\scripts\stop-kafka.ps1
```

## Topics

Demarre le broker Kafka, puis cree les topics du TP :

```powershell
cd tp-kafka-java
.\scripts\create-topics.ps1
```

Topics crees :

- `ventes` : 3 partitions
- `commandes` : 3 partitions
- `pos-events` : 4 partitions, cle = ville
- `alertes-retours` : 1 partition
- `logs-application` : 4 partitions
- `stress-test` : 6 partitions
- `etat-utilisateurs` : 3 partitions, `cleanup.policy=compact`

## Compilation et tests

```powershell
cd tp-kafka-java
mvn clean test
```

## Partie 4

Terminal 1 :

```powershell
mvn exec:java "-Dexec.mainClass=tn.utm.kafka.SimpleConsumer"
```

Terminal 2 :

```powershell
mvn exec:java "-Dexec.mainClass=tn.utm.kafka.SimpleProducer"
```

Serialisation JSON :

```powershell
mvn exec:java "-Dexec.mainClass=tn.utm.kafka.CommandeJsonConsumer"
mvn exec:java "-Dexec.mainClass=tn.utm.kafka.CommandeJsonProducer"
```

Serializer custom :

```powershell
mvn exec:java "-Dexec.mainClass=tn.utm.kafka.CommandeCustomConsumer"
mvn exec:java "-Dexec.mainClass=tn.utm.kafka.CommandeCustomProducer"
```

## Mini-projet

Terminal 1 :

```powershell
mvn exec:java "-Dexec.mainClass=tn.utm.kafka.ChiffreAffairesParVille"
```

Terminal 2 :

```powershell
mvn exec:java "-Dexec.mainClass=tn.utm.kafka.DetecteurAnomalies"
```

Executions courtes pour test :

```powershell
mvn exec:java "-Dexec.mainClass=tn.utm.kafka.ChiffreAffairesParVille" "-Dexec.args=--group ca-test --max-records 20"
mvn exec:java "-Dexec.mainClass=tn.utm.kafka.DetecteurAnomalies" "-Dexec.args=--group alerte-test --max-records 20"
```

Terminal 3 :

```powershell
mvn exec:java "-Dexec.mainClass=tn.utm.kafka.SimulateurCaisse" "-Dexec.args=--caisse CAISSE-TUNIS-01"
```

Execution courte pour test :

```powershell
mvn exec:java "-Dexec.mainClass=tn.utm.kafka.SimulateurCaisse" "-Dexec.args=--caisse CAISSE-TUNIS-01 --count 20"
```

Deux simulateurs en parallele :

```powershell
mvn exec:java "-Dexec.mainClass=tn.utm.kafka.SimulateurCaisse" "-Dexec.args=--caisse CAISSE-TUNIS-01"
mvn exec:java "-Dexec.mainClass=tn.utm.kafka.SimulateurCaisse" "-Dexec.args=--caisse CAISSE-SOUSSE-02"
```

Trois instances de `ChiffreAffairesParVille` doivent etre lancees avec le meme groupe `ca-1`. Kafka repartira les 4 partitions du topic `pos-events` entre les consommateurs actifs.

## Configuration

Par defaut, les programmes utilisent `localhost:9092`. Pour un autre broker :

```powershell
$env:KAFKA_BOOTSTRAP_SERVERS = "localhost:9092"
mvn exec:java "-Dexec.mainClass=tn.utm.kafka.SimulateurCaisse"
```

Ou :

```powershell
mvn exec:java "-Dexec.mainClass=tn.utm.kafka.SimulateurCaisse" "-Dexec.args=--bootstrap localhost:9092"
```

## Lag du groupe CA

Avec Kafka installe dans `KAFKA_HOME` :

```powershell
.\scripts\lag-ca.ps1
```

Equivalent direct Windows :

```powershell
& "$env:KAFKA_HOME\bin\windows\kafka-consumer-groups.bat" --bootstrap-server localhost:9092 --describe --group ca-1
```
