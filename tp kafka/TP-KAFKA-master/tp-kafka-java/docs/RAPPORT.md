# Rapport TP Kafka
Rayen Riahi IGL3
## 1. Architecture

Le projet met en place un deploiement mono-broker Kafka en mode KRaft. Le mini-projet utilise un topic d'entree `pos-events` a 4 partitions. Les simulateurs de caisse produisent les messages avec la ville comme cle Kafka, ce qui permet de garder l'ordre des evenements d'une meme ville.

Cluster id genere pendant l'installation locale : `08Sx9DidTPu99wtGSxm81Q`.

Deux traitements consomment le meme topic avec des groupes differents :

- `ChiffreAffairesParVille`, groupe `ca-1`, calcule le chiffre d'affaires cumule par ville.
- `DetecteurAnomalies`, groupe `alerte-1`, detecte les retours superieurs a 200 DT et publie une alerte dans `alertes-retours`.

Comme les groupes sont differents, chaque traitement recoit tous les messages.

## 2. Choix techniques

Les producers sont configures avec `acks=all` et `enable.idempotence=true` pour eviter les doublons produits par des retries reseau. Les consumers utilisent `enable.auto.commit=false` et appellent `commitSync()` apres traitement du batch. Ce choix donne une semantique at-least-once : un message peut etre rejoue apres une panne, mais il n'est pas confirme avant son traitement.

Les messages metier sont serialises en JSON avec Jackson. Ce format est lisible et pratique pour le TP. Dans un contexte de production, Avro ou Protobuf avec schema registry seraient plus adaptes si les volumes sont importants ou si l'evolution de schema doit etre controlee.

## 3. Tests a realiser

1. Demarrer Kafka et creer les topics avec `TopicInitializer`.
2. Lancer `ChiffreAffairesParVille`.
3. Lancer `DetecteurAnomalies`.
4. Lancer un ou plusieurs `SimulateurCaisse`.
5. Observer les totaux affiches toutes les 5 secondes.
6. Consommer `alertes-retours` pour verifier les retours anormaux.
7. Lancer trois instances de `ChiffreAffairesParVille` et observer le rebalance.
8. Tuer une instance puis verifier que les partitions sont reprises par les autres.
9. Executer `kafka-consumer-groups --describe --group ca-1` pour observer le LAG.

## 4. Analyse des rebalances

Avec 4 partitions sur `pos-events`, Kafka peut repartir le travail entre au plus 4 consommateurs actifs du groupe `ca-1`. Avec 3 instances, les partitions sont reparties entre les trois processus. Quand une instance s'arrete, le groupe detecte le depart, lance un rebalance, puis reaffecte les partitions restantes aux membres encore vivants.

Pendant le rebalance, la consommation peut etre temporairement suspendue. Les messages lus mais non commites avant une panne sont relus par le nouveau proprietaire de la partition. C'est le comportement attendu avec des commits manuels et une semantique at-least-once.

## 5. Limites du mono-broker

Le deploiement mono-broker est suffisant pour apprendre les topics, partitions, offsets, groupes et APIs Java. Il n'offre cependant aucune tolerance aux pannes : si le broker tombe, toutes les lectures et ecritures s'arretent. Le facteur de replication vaut 1, donc une perte disque peut entrainer une perte de donnees. En production, il faut plusieurs brokers, un facteur de replication de 3, une configuration `min.insync.replicas` coherente et une supervision du LAG, du disque, de la latence et des erreurs producer.

## 6. Captures a inserer

Ajouter les captures suivantes apres execution locale :

- Demarrage reussi du broker Kafka.
- Creation des topics.
- Execution du simulateur.
- Affichage du chiffre d'affaires par ville.
- Detection d'une alerte de retour anormal.
- Description du groupe `ca-1` avant et apres rebalance.

## 7. Conclusion

Le TP montre que Kafka se comporte comme un journal d'evenements persistant. Les producers ecrivent dans des topics partitionnes, tandis que chaque groupe de consommateurs avance avec ses propres offsets. Le partitionnement permet le parallelisme, mais impose de choisir les cles et le nombre de partitions avec soin. Les commits manuels ameliorent la fiabilite, au prix d'une possible relecture des messages en cas de panne.
