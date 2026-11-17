\# SahlPay — Plateforme Big Data



Projet académique EMSI : analyse de paiements et de transferts

avec Apache Spark, Kafka et MinIO.



\## Avancement



\- Partie 1 : cluster Docker Compose et validation de Spark.

\- Partie 2 : analyse batch avec les RDD.

\- Partie 3 : DataFrames, SQL, jointures et stockage Parquet.

\- Parties 4 à 6 : à réaliser.



\## Environnement



| Composant | Version |

|---|---|

| Apache Spark | 3.5.3 |

| Hadoop / connecteur hadoop-aws | 3.3.4 |

| Apache Kafka | 3.9.0, mode KRaft |

| MinIO | RELEASE.2025-09-07T16-13-09Z |

| JupyterLab | 4.2.5 |

| kafka-python | 2.0.2 |

| Matplotlib | 3.7.5 |

| NetworkX | 3.1 |



Le cluster comprend un Master et deux Workers.

Chaque Worker dispose d'un cœur et de 1 Gio de mémoire.



\## Prérequis



\- Docker Desktop démarré avec des conteneurs Linux.

\- Docker Compose v2.

\- Accès Internet pour télécharger les images et les dépendances Maven.



\## Particularité de l'image MinIO



Le Compose utilise une image locale nommée :



`sahlpay-minio:2025-09-07`



Elle doit être disponible avant le premier démarrage.

Sur la machine d'origine, elle a été créée avec :



```powershell

docker tag minio/minio:latest sahlpay-minio:2025-09-07

```



Pour transférer cette image vers une autre machine :



```powershell

docker save -o sahlpay-minio.tar sahlpay-minio:2025-09-07

```



Puis, sur la machine destinataire :



```powershell

docker load -i sahlpay-minio.tar

```



L'archive Docker est transférée séparément et exclue de Git.



\## Premier lancement



Depuis la racine du projet :



```powershell

docker compose build spark-master

```



Initialiser les permissions du volume Kafka :



```powershell

docker compose run --rm --no-deps --user 0:0 --entrypoint /bin/sh kafka -c "chown -R 1000:1000 /tmp/kraft-combined-logs"

```



Démarrer les services :



```powershell

docker compose up -d --no-build

docker compose ps -a

```



Créer le topic Kafka :



```powershell

docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:19092 --create --if-not-exists --topic transactions --partitions 3 --replication-factor 1

```



Dans la console MinIO, créer le bucket `lake`.



\## Interfaces locales



| Interface | Adresse |

|---|---|

| Spark Master | http://localhost:8080 |

| Spark Worker 1 | http://localhost:8081 |

| Spark Worker 2 | http://localhost:8082 |

| Spark application UI | http://localhost:4040 |

| MinIO | http://localhost:9001 |

| JupyterLab | http://localhost:8888/lab?token=sahlpay-local-2026 |



MinIO : utilisateur `sahlpay`, mot de passe `sahlpay-local-2026`.

Ces identifiants sont destinés à la démonstration locale.



L'interface Spark sur le port 4040 est disponible lorsqu'une

SparkSession est active sur ce port.



\## Génération de l'historique



Le générateur annoncé dans l'énoncé n'étant pas disponible,

nous avons développé `scripts/producer.py`.



```powershell

docker compose exec jupyter python3 scripts/producer.py --mode file --n 50000

```



Le fichier est créé dans `data/transactions\_history.jsonl`.

Il contient 50 000 événements, dont 1 000 doublons.



Le générateur inclut des retards simulés et trois scénarios :

appareil partagé, transferts circulaires et compte collecteur.

La vérité terrain est enregistrée séparément dans

`data/injected\_scenarios\_FILE-42.json`.



Charger l'historique dans MinIO à l'emplacement :



`lake/bronze/history/transactions\_history.jsonl`



\## Exécution des notebooks



Exécuter les cellules dans l'ordre :



1\. `notebooks/01\_cluster.ipynb`

2\. `notebooks/02\_batch\_rdd.ipynb`

3\. `notebooks/03\_batch\_sql.ipynb`



Avant de passer au notebook suivant, exécuter `spark.stop()`

puis arrêter son kernel pour libérer les ressources.



Les notebooks des parties 2 et 3 téléchargent le connecteur

`org.apache.hadoop:hadoop-aws:3.3.4` et ses dépendances.



\## Résultats batch



\- 50 000 événements lus depuis MinIO.

\- 15 086 événements COMPLETED.

\- Résultats par ville identiques avec RDD, DataFrame et SQL.

\- Jointure de 10 539 événements P2M COMPLETED avec les commerçants.

\- Aucun commerçant référencé absent du référentiel.

\- 50 000 événements enregistrés en Parquet, partitionnés par ville.



Destination Parquet :



`lake/silver/transactions\_history/`



Les analyses batch incluent les doublons et les événements COMPLETED

éventuellement suivis de REVERSED. Les montants ne représentent donc

pas des encaissements nets définitifs.



Le mode Kafka du générateur est préparé mais reste à valider

avec les traitements streaming en partie 4.



\## Arrêt et reprise



```powershell

docker compose stop

docker compose start

```



Les volumes conservent les données entre les arrêts.

