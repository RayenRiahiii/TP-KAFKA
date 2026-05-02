# Reponses aux questions du TP
Rayen Riahi IGL3

## Exercice 3.A

Sans cle, le producer Kafka utilise le partitionneur sticky : il envoie des lots successifs vers une partition choisie afin d'ameliorer le debit. Les messages ne sont donc pas forcement repartis parfaitement a parts egales sur 4 partitions, surtout avec un petit volume de messages.

## Exercice 3.B

Tous les messages qui portent la meme cle vont dans la meme partition, car Kafka calcule une partition a partir du hash de la cle. L'ordre est garanti seulement a l'interieur d'une partition, donc seulement pour les messages d'une meme cle si cette cle garde le meme mapping de partition.

Si le topic passe de 4 a 8 partitions, le resultat du calcul `hash(cle) % nombrePartitions` change. Une meme cle peut donc etre envoyee vers une nouvelle partition, ce qui peut casser l'ordre global observe pour cette cle entre les anciens et les nouveaux messages.

## Exercice 3.C

Deux consommateurs dans le meme groupe se partagent les partitions du topic. Avec 4 partitions, Kafka peut par exemple affecter 2 partitions a chaque consommateur. Si un consommateur s'arrete, Kafka declenche un rebalance et l'autre consommateur reprend les partitions liberees. Deux consommateurs dans deux groupes differents lisent chacun tous les messages, car les offsets sont propres a chaque groupe.

## Exercice 4.A

Deux instances de `SimpleConsumer` avec le meme `group.id=groupe-java-1` se partagent les partitions du topic `ventes`. Un message donne n'est traite que par une seule instance du groupe. Le parallelisme maximal est limite par le nombre de partitions : avec 3 partitions, au plus 3 consommateurs du meme groupe peuvent travailler activement.

## Exercice 4.B

Sans idempotence, si le broker tombe pendant l'envoi, le producer peut retenter un message dont l'ecriture a peut-etre deja reussi cote broker. Cela peut creer des doublons. Avec idempotence, Kafka associe un identifiant de producer et des numeros de sequence aux batches envoyes. Le broker peut reconnaitre une retransmission et eviter d'ecrire deux fois le meme batch dans une partition.

L'idempotence ne remplace pas les transactions : elle protege surtout les ecritures repetitives du producer vers une partition. Pour une garantie de bout en bout read-process-write, il faut utiliser les transactions Kafka et committer les offsets dans la transaction.

## Exercice 5.A

Avec 1 million de messages envoyes a 10 000 messages/seconde et un seul consumer, le LAG augmente si le consumer traite moins vite que le debit d'entree. Il diminue si le consumer rattrape le producer apres la fin du test. En ajoutant 5 consommateurs dans le meme groupe sur un topic a 6 partitions, Kafka peut utiliser jusqu'a 6 consommateurs actifs, ce qui augmente le debit de lecture et doit reduire le LAG si le traitement n'est pas le goulot d'etranglement.

## Exercice 5.B

La compaction ne se declenche pas immediatement apres chaque message. Elle est executee par les threads de log cleaner quand un segment est eligible et quand le ratio de donnees nettoyables depasse notamment `log.cleaner.min.cleanable.ratio`. Un tombstone supprime une cle seulement apres une compaction ulterieure et apres la fenetre de retention des tombstones.

## Mini-projet

Le mini-projet utilise deux groupes de consommateurs differents :

- `ca-1` pour le calcul du chiffre d'affaires par ville
- `alerte-1` pour la detection des retours anormaux

Comme les groupes sont differents, chaque application lit tous les evenements de `pos-events`. Le partitionnement par ville conserve l'ordre des evenements d'une meme ville dans une partition. Les commits manuels sont effectues apres traitement du batch ; en cas d'arret brutal avant commit, les messages non confirmes peuvent etre rejoues par un autre consommateur apres le rebalance.
