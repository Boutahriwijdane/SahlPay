# SahlPay — Plateforme Big Data

Projet académique EMSI : analyse batch et streaming de paiements et de transferts avec Apache Spark, Kafka, MinIO, Delta Lake, GraphFrames et GraphX.

Les anomalies détectées sont des signaux à examiner, pas des preuves automatiques de fraude.

## Fonctionnalités réalisées

- Partie 1 : cluster Docker Compose, Master Spark et deux Workers.
- Partie 2 : analyses batch avec les RDD.
- Partie 3 : DataFrames, SQL, jointures, optimisation et stockage Parquet.
- Partie 4 : Structured Streaming depuis Kafka, console, Bronze et watermark.
- Partie 5 : nettoyage, dédoublonnage, enrichissement, fenêtres temporelles, Silver Parquet, Gold Delta et reprise par checkpoint.
- Partie 6 : motifs GraphFrames, algorithmes GraphX, comparaison des degrés, signalements et visualisation.

## Environnement

| Composant | Version |
|---|---|
| Apache Spark | 3.5.3 |
| Scala | 2.12.18 |
| Java | OpenJDK 11.0.24 |
| Hadoop / connecteur hadoop-aws | 3.3.4 |
| Apache Kafka | 3.9.0, mode KRaft |
| MinIO | RELEASE.2025-09-07T16-13-09Z |
| Delta Lake | 3.2.0 |
| GraphFrames | 0.8.4-spark3.5-s_2.12 |
| JupyterLab | 4.2.5 |
| kafka-python | 2.0.2 |
| Matplotlib | 3.7.5 |
| NetworkX | 3.1 |

Le cluster comprend un Master et deux Workers. Chaque Worker dispose d’un cœur et de 1 Gio de mémoire. Les sessions utilisées demandent deux cœurs au total et 512 Mio par Executor.

## Organisation du projet

- `docker-compose.yml` : services et volumes.
- `docker/Dockerfile` : image Spark et environnement Python.
- `data/merchants.json` : référentiel de 300 commerçants.
- `scripts/producer.py` : génération de fichiers et publication Kafka.
- `notebooks/` : traitements PySpark des six parties.
- `graphx/analyse_graphx.scala` : analyse GraphX en Scala.
- `notebooks/figures/` : visualisations générées.
- `captures/` : preuves d’exécution.
- `rapport/` : rapport du projet.

Les données générées, les fichiers de scénarios injectés et les archives Docker sont exclus de Git.

## Prérequis

- Docker Desktop démarré avec des conteneurs Linux.
- Docker Compose v2.
- Accès Internet pour télécharger les images et dépendances.
- Image MinIO locale disponible avant le premier démarrage.

Les commandes suivantes sont exécutées depuis la racine du projet.

## Image MinIO

Le Compose utilise l’image locale :

`sahlpay-minio:2025-09-07`

Sur la machine d’origine, elle a été créée à partir de l’image MinIO disponible avec :

```cmd
docker tag minio/minio:latest sahlpay-minio:2025-09-07
```

Cette commande ne garantit pas la même version si `latest` change. Pour reproduire l’environnement utilisé, transférer l’image conservée :

```cmd
docker save -o sahlpay-minio.tar sahlpay-minio:2025-09-07
```

Sur la machine destinataire :

```cmd
docker load -i sahlpay-minio.tar
```

L’archive est transférée séparément et exclue de Git.

## Premier lancement

Construire l’image Spark partagée :

```cmd
docker compose build spark-master
```

Initialiser les permissions du volume Kafka :

```cmd
docker compose run --rm --no-deps --user 0:0 --entrypoint /bin/sh kafka -c "chown -R 1000:1000 /tmp/kraft-combined-logs"
```

Démarrer les services :

```cmd
docker compose up -d --no-build
docker compose ps -a
```

Créer le topic :

```cmd
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:19092 --create --if-not-exists --topic transactions --partitions 3 --replication-factor 1
```

Le topic utilise trois partitions et un facteur de réplication de 1.

Créer le bucket `lake` dans la console MinIO, ou avec le client déjà présent dans le conteneur :

```cmd
docker compose exec minio mc alias set local http://localhost:9000 sahlpay sahlpay-local-2026
docker compose exec minio mc mb --ignore-existing local/lake
```

## Interfaces locales

| Interface | Adresse |
|---|---|
| Spark Master | http://localhost:8080 |
| Spark Worker 1 | http://localhost:8081 |
| Spark Worker 2 | http://localhost:8082 |
| Spark application UI | http://localhost:4040 |
| MinIO | http://localhost:9001 |
| JupyterLab | http://localhost:8888/lab?token=sahlpay-local-2026 |

MinIO : utilisateur `sahlpay`, mot de passe `sahlpay-local-2026`.

Ces identifiants servent uniquement à la démonstration locale.

L’interface Spark sur le port 4040 est disponible lorsqu’une application utilise ce port.

## Dépendances Spark

Les notebooks configurent les packages nécessaires avec `spark.jars.packages` :

- Stockage S3A : `org.apache.hadoop:hadoop-aws:3.3.4`.
- Source Kafka : `org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3`.
- Delta Lake : `io.delta:delta-spark_2.12:3.2.0`.
- GraphFrames : `graphframes:graphframes:0.8.4-spark3.5-s_2.12`.

GraphFrames utilise le dépôt `https://repos.spark-packages.org`. Son interface Python est chargée depuis le JAR dans le notebook 6.

GraphX est fourni avec Spark et s’exécute en Scala.

## Ordre d’exécution

1. `notebooks/01_cluster.ipynb`
2. `notebooks/02_batch_rdd.ipynb`
3. `notebooks/03_batch_sql.ipynb`
4. `notebooks/04_streaming_kafka.ipynb`
5. `notebooks/05_pipeline_production.ipynb`
6. `notebooks/06_graph_analysis.ipynb`

Avant de changer de notebook, arrêter les requêtes actives puis Spark :

```python
for requete in spark.streams.active:
    requete.stop()

spark.stop()
```

Enregistrer le notebook et arrêter son kernel pour libérer les ressources.

Les cellules de tests, de reprise et de migration constituent des étapes distinctes. Une migration ponctuelle Gold ne doit pas être rejouée pendant un lancement normal.

## Parties 2 et 3 — Historique batch

Le générateur annoncé dans l’énoncé n’étant pas disponible, nous avons développé `scripts/producer.py`.

```cmd
docker compose exec jupyter python3 scripts/producer.py --mode file --n 50000
```

Le fichier `data/transactions_history.jsonl` contient 50 000 événements, dont 1 000 doublons.

Le générateur inclut des retards simulés et trois scénarios : appareil partagé, transferts circulaires et compte collecteur. Les étiquettes de référence sont enregistrées séparément dans :

`data/injected_scenarios_FILE-42.json`

Charger l’historique dans MinIO à l’emplacement :

`lake/bronze/history/transactions_history.jsonl`

Résultats observés :

- 50 000 événements lus.
- 15 086 événements `COMPLETED`.
- Résultats par ville identiques avec RDD, DataFrame et SQL.
- Jointure de 10 539 événements P2M `COMPLETED` avec les commerçants.
- Aucun commerçant référencé absent du référentiel.
- 50 000 événements enregistrés sous `lake/silver/transactions_history/`, partitionnés par ville.

Ces analyses batch incluent les doublons et les événements `COMPLETED` éventuellement suivis de `REVERSED`. Les montants ne sont pas des encaissements nets définitifs.

## Partie 4 — Kafka et Structured Streaming

Démarrer les requêtes du notebook 4, puis lancer le producteur dans un terminal séparé :

```cmd
docker compose exec jupyter python3 -u scripts/producer.py --mode kafka --rate 20
```

Arrêter le producteur avec `Ctrl+C`.

Dans Docker, le bootstrap Kafka utilisé est `kafka:19092`.

Le notebook réalise :

- la lecture streaming du topic `transactions` ;
- le décodage de `value` avec `from_json` et un schéma explicite ;
- l’affichage brut en console avec `append` ;
- l’écriture parallèle dans `lake/bronze/transactions_raw/` ;
- le comptage par ville et statut en console avec `complete` ;
- un test de watermark de dix minutes.

Bronze conserve les messages JSON bruts, ligne par ligne. Les fichiers portent l’extension `.txt`, car le sink `text` préserve le contenu JSON d’origine.

Chaque requête persistante possède son propre checkpoint.

Un événement avec quinze minutes de retard a été retrouvé dans Bronze. Un test isolé avec un événement retardé d’environ seize minutes confirme son exclusion de l’agrégation avec état, tandis que le cas normal est accepté.

Le watermark agit sur les opérations avec état concernées ; il ne supprime pas les messages déjà archivés dans Bronze.

## Partie 5 — Pipeline de production

### Silver

Le notebook 5 applique :

- les contrôles de qualité ;
- l’exclusion des messages de test ;
- un watermark de dix minutes ;
- `dropDuplicates(["tx_id", "status"])` ;
- une jointure stream-static avec les commerçants ;
- les colonnes `amount_band` et `date`.

Destination :

`lake/silver/transactions_clean/`

Format : Parquet, partitionné par `city` et `date`.

### Définitions des KPI corrigés

| Fenêtre | Indicateurs |
|---|---|
| Fixe de dix minutes, par ville | Nombre de transactions `COMPLETED` et montant correspondant |
| Glissante de dix minutes, pas de cinq minutes, par ville | `REJECTED / (COMPLETED + REJECTED) × 100` |
| Session par appareil, inactivité de cinq minutes | Nombre de transactions distinctes, nombre d’événements, durée d’activité et durée de fenêtre |

Les contrôles effectués sur Silver confirment au maximum un événement `COMPLETED` ou `REJECTED` par transaction dans les données analysées. Cette hypothèse doit rester vérifiée pour interpréter les comptages comme des décisions uniques.

Les statuts intermédiaires et `REVERSED` sont exclus du dénominateur du taux de rejet. Les montants complétés restent bruts des annulations ultérieures.

Destination Delta des KPI fixes :

`lake/gold/kpi_city_10min/`

Les agrégations utilisent `complete`. Pour traiter les fichiers disponibles puis terminer :

```python
.trigger(availableNow=True)
```

Pour une démonstration alimentée en continu :

```python
.trigger(processingTime="20 seconds")
```

Changer de déclenchement uniquement lorsque la requête précédente est arrêtée, en conservant le checkpoint correspondant au même calcul.

### Validation observée

Sur les données de l’expérimentation :

- 12 832 événements Silver, sans doublon de clé `(tx_id, status)`.
- 3 887 transactions `COMPLETED`, représentant 9 343 733,79 MAD.
- 524 transactions `REJECTED`.
- Aucun écart entre les KPI streaming corrigés et leur référence batch.
- 8 822 contributions aux fenêtres glissantes, dont 1 048 rejetées : chaque décision appartient à deux fenêtres.
- Historique Delta observé jusqu’à la version 26.

La version 11 correspond à la migration batch du schéma. Les versions 12 à 26 correspondent à la reconstruction streaming corrigée. Les anciens agrégats par événement sont conservés dans les versions antérieures.

### Checkpoints corrigés

- Silver : `lake/checkpoints/p5_silver/`
- Gold corrigé : `lake/checkpoints/p5_gold_tumbling_corrige_v2/`
- Rejets corrigés : `lake/checkpoints/p5_sliding_rejets_corrige_v2/`
- Sessions : `lake/checkpoints/p5_sessions_appareils_v2/`

Un changement de logique avec état peut nécessiter un nouveau checkpoint. Ne pas réutiliser les anciens checkpoints des KPI par événement pour les KPI corrigés.

### Test de reprise

1. Arrêter la requête Silver après rattrapage.
2. Relever le volume et les offsets du checkpoint.
3. Laisser le producteur fonctionner environ deux minutes.
4. Vérifier que Silver reste inchangée pendant l’arrêt.
5. Redémarrer la même requête Silver avec le même checkpoint.
6. Comparer les offsets atteints, les comptages et les doublons.

Résultats observés :

- Avant arrêt : 9 817 événements.
- Après reprise : 12 832 événements.
- Nouveaux événements conservés : 3 015.
- Aucune clé dupliquée.
- Second redémarrage sans nouveaux messages : volume inchangé.

| Partition | Offset de fin Kafka | Offset du checkpoint |
|---|---|---|
| 0 | 4400 | 4400 |
| 1 | 4385 | 4385 |
| 2 | 4507 | 4507 |

Ces offsets désignent la position suivante à lire, pas le dernier offset conservé dans Silver.

Commandes de contrôle :

```cmd
docker compose exec kafka /opt/kafka/bin/kafka-get-offsets.sh --bootstrap-server kafka:19092 --topic transactions --time -1
```

```cmd
docker compose exec kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server kafka:19092 --list
```

```cmd
docker compose exec kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server kafka:19092 --describe --all-groups
```

Aucun groupe n’a été retourné pendant l’expérimentation. Spark reprend ici à partir de ses checkpoints, sans utiliser des offsets de consommation classiques validés dans Kafka.

Le test vérifie le rattrapage des offsets et l’absence de doublons observés. Il ne compare pas exhaustivement chaque événement attendu après nettoyage et filtrage.

### Garanties et limites

La reprise repose sur la source Kafka rejouable, les checkpoints et les mécanismes de validation des sinks fichiers et Delta, en conservant les mêmes destinations et checkpoints.

L’exactly-once des écritures est distinct du dédoublonnage métier. La console ne constitue pas un sink transactionnel : un batch rejoué peut être affiché à nouveau.

L’état du dédoublonnage peut croître avec les clés rencontrées. Le mode `complete` conserve les anciens groupes des agrégations : cette configuration de démonstration n’assure pas une taille d’état bornée en production.

## Partie 6 — GraphFrames et GraphX

### Construction du graphe

Le notebook 6 utilise les transactions `COMPLETED` uniques de Silver.

Identifiants textuels stables :

- `wallet:…` pour les comptes ;
- `device:…` pour les appareils ;
- `merchant:…` pour les commerçants.

Relations :

- `USES_DEVICE` : compte vers appareil ;
- `PAYS` : compte vers commerçant ;
- `TRANSFERS_TO` : compte vers compte.

Chaque relation agrège le nombre et le montant total des transactions. Aucune arête orpheline n’est conservée.

Les identifiants numériques `Long` sont sauvegardés dans une table de correspondance commune aux analyses. Ils sont réutilisés pour cet export ; une nouvelle numérotation sur un autre ensemble de sommets peut les modifier.

### Analyse GraphFrames

Le notebook utilise `find()` pour rechercher :

- les appareils partagés ;
- les cycles dirigés de trois comptes ;
- les chaînes compte → compte → commerçant.

Il calcule également les degrés entrants et sortants.

Les données communes sont exportées sous :

- `lake/gold/graph_analysis/input/vertices/`
- `lake/gold/graph_analysis/input/edges/`

### Lancement GraphX en Scala

Après l’export du notebook 6, exécuter `spark.stop()` pour libérer le cluster.

Depuis CMD, lancer :

```cmd
docker compose exec jupyter /opt/spark/bin/spark-shell ^
  --master spark://spark-master:7077 ^
  --name SahlPay-Partie6-GraphX ^
  --packages org.apache.hadoop:hadoop-aws:3.3.4 ^
  --conf spark.driver.host=jupyter ^
  --conf spark.driver.bindAddress=0.0.0.0 ^
  --conf spark.cores.max=2 ^
  --conf spark.executor.cores=1 ^
  --conf spark.executor.memory=512m ^
  --conf spark.sql.shuffle.partitions=2 ^
  --conf spark.sql.session.timeZone=UTC ^
  --conf spark.hadoop.fs.s3a.endpoint=http://minio:9000 ^
  --conf spark.hadoop.fs.s3a.access.key=sahlpay ^
  --conf spark.hadoop.fs.s3a.secret.key=sahlpay-local-2026 ^
  --conf spark.hadoop.fs.s3a.path.style.access=true ^
  --conf spark.hadoop.fs.s3a.connection.ssl.enabled=false ^
  --conf spark.hadoop.fs.s3a.aws.credentials.provider=org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider
```

Dans l’invite Scala, exécuter séparément :

```scala
:load /opt/project/graphx/analyse_graphx.scala
```

```scala
AnalyseSahlPayGraphX.run(spark)
```

Le script construit le graphe des transferts et calcule les degrés, les composantes faiblement connexes et PageRank.

Les contrôles du script sont fixés à l’export de l’expérimentation : 1 025 comptes et 906 relations de transfert. Si le jeu de données change, vérifier ces nouveaux effectifs et adapter les contrôles.

Quitter le shell :

```scala
:quit
```

Recréer ensuite la session Spark du notebook 6 et reprendre les cellules de comparaison et de restitution. Recharger les DataFrames depuis les exports Parquet ; les anciens DataFrames liés à la session arrêtée ne sont plus utilisables.

### Résultats observés

- 3 887 transactions complétées utilisées.
- 2 297 sommets : 1 025 comptes, 972 appareils et 300 commerçants.
- 3 958 arêtes : 986 relations appareil, 2 066 paiements et 906 relations de transfert.
- Appareil partagé : 15 comptes, 30 transactions.
- Collecteur : 30 émetteurs, 60 virements, 1 189,76 MAD.
- Deux cycles dirigés de longueur trois, dont le cycle injecté.
- 1 772 chaînes compte → compte → commerçant.
- Plus grande composante de transferts : 693 comptes.
- Composante du collecteur : 31 comptes.
- Degrés GraphFrames et GraphX identiques sur les 1 025 comptes.

PageRank est calculé sur les relations agrégées, sans pondération par les montants ou les volumes. Il mesure une position structurelle, pas une probabilité de fraude.

### Règles de signalement

| Règle | Seuil exploratoire |
|---|---|
| Appareil partagé | Au moins cinq comptes distincts |
| Compte collecteur | Au moins dix émetteurs distincts |
| Volume reçu | Au moins vingt virements complétés |
| Grande composante | Au moins trente comptes |
| Cycle | Cycle dirigé de trois comptes distincts |

Les cinq règles produisent sept signalements. Certains concernent le même réseau ou le même compte.

Les trois structures injectées sont retrouvées. Pour les trois règles correspondantes, quatre alertes sont produites, dont un cycle hors injections. Il s’agit d’une évaluation par rapport aux étiquettes synthétiques, pas d’une mesure sur des fraudes réelles.

### Restitution

Les résultats sont stockés sous :

`lake/gold/graph_analysis/`

Principaux sous-dossiers :

- `input/` : tables communes et correspondance numérique.
- `comparison/` : degrés et mesures de temps.
- `graphx/` : composantes et PageRank.
- `indicators/` : indicateurs des appareils et comptes.
- `motifs/` : appareils partagés, cycles et chaînes.
- `anomalies/` : signalements des quatre règles initiales.
- `anomalies_volume/` : signalements du volume de virements reçus.
- `evaluation/` : vérification des scénarios injectés.

Les exports concernés sont partitionnés par `type_anomalie`.

Visualisations :

- `notebooks/figures/p6_modele_graphe.png`
- `notebooks/figures/p6_reseau_collecteur.png`

Les motifs agrégés ne prouvent ni l’ordre chronologique des opérations ni la circulation des mêmes fonds. Les temps mesurés pour les API restent indicatifs, car les conditions de cache diffèrent.

## Inspection du Data Lake

Le client `mc` est déjà présent dans le conteneur MinIO.

```cmd
docker compose exec minio mc alias set local http://localhost:9000 sahlpay sahlpay-local-2026
```

Listing complet :

```cmd
docker compose exec minio mc ls --recursive local/lake/
```

Sauvegarder le listing après création du dossier `captures` :

```cmd
docker compose exec minio mc ls --recursive local/lake/ > captures\contenu_lake.txt
```

Exports des signalements :

```cmd
docker compose exec minio mc ls --recursive local/lake/gold/graph_analysis/anomalies/
```

```cmd
docker compose exec minio mc ls --recursive local/lake/gold/graph_analysis/anomalies_volume/
```

## Arrêt et reprise des services

```cmd
docker compose stop
docker compose start
```

Les volumes conservent les données entre les arrêts. La reprise des requêtes streaming nécessite également de conserver leurs checkpoints et de relancer les cellules correspondantes.

## Portée des résultats

Les nombres présentés correspondent aux données produites pendant l’expérimentation. Une nouvelle exécution Kafka peut produire d’autres effectifs et montants.

Kafka fonctionne ici avec un seul broker et une réplication de 1. Le déploiement est destiné à l’apprentissage et à la démonstration locale.