# PEDALI.MA

Plateforme Big Data pour un service de mobilite partagee (projet en binome).

## Description du projet

Pedali.ma est un service fictif de velos, velos electriques et trottinettes en libre-service, deploye dans quatre villes
marocaines (Casablanca, Rabat, Marrakech, Tanger) avec 400 stations. Chaque trajet genere des evenements (reservation,
deverrouillage, fin de trajet, annulation, panne) qui arrivent en continu et en grand volume.

Ce projet construit la chaine de traitement de ces donnees, de l'ingestion a l'analyse :

- **Ingestion** : un producteur Kafka rejoue ou simule le flux d'evenements (retards, doublons et pannes inclus).
- **Traitement distribue** : Apache Spark sur un cluster (1 Master, 2 Workers) avec RDD, DataFrames, Spark SQL et UDF.
- **Streaming** : Spark Structured Streaming lit le topic Kafka, avec watermark pour gerer les evenements en retard.
- **Stockage en couches** : lac de donnees MinIO (S3) organise en Bronze (brut), Silver (nettoye) et Gold (indicateurs)
  au format Delta Lake, avec reprise apres arret grace aux checkpoints.
- **Analyse de graphes** : le reseau de stations modelise avec GraphFrames et GraphX (degres, soldes nets, PageRank,
  corridors) pour reperer les stations a reequilibrer.

```
Producteur  ->  Kafka  ->  Spark Structured Streaming  ->  MinIO : Bronze -> Silver -> Gold (Delta)
(evenements)   (topic trips)                                                      |
                                                                  GraphFrames / GraphX (analyse du reseau)
```

| Jalon | Contenu | Rapport |
|---|---|---|
| Jalon 1 | Parties 1 a 3 : environnement, RDD, DataFrames / SQL / UDF, export Parquet | [docs/rapport_jalon1.pdf](docs/rapport_jalon1.pdf) |
| Jalon 2 | Parties 4 a 6 : streaming Kafka, pipeline Bronze / Silver / Gold (Delta), graphes | [docs/rapport_jalon2.pdf](docs/rapport_jalon2.pdf) |

Technologies : Apache Spark 3.5, Kafka (KRaft), Delta Lake, MinIO, GraphFrames, GraphX (Scala), Docker Compose, Jupyter, Python 3.11.

Organisation du depot : `data/` (generation et validation des donnees), `producer/` (producteur Kafka), `pipeline/` (traitements Spark),
`graphframes/` et `graphx/` (graphes), `notebooks/` (Jupyter), `docker/` (cluster), `tests/`, `reports/` (preuves d'execution) et `docs/`.

## Organisation en binome

Le projet est realise en binome, avec une repartition des roles. `main` est la branche de reference et contient la version finale.
Les branches `personne1`, `personne2`, `jalon1` et `jalon2` sont des instantanes (tous au meme commit du 6 decembre 2026, ancetre de `main`) :
elles ne sont plus mises a jour et ne contiennent donc pas les derniers correctifs. Le travail de chaque membre se lit dans le suivi des taches
et dans les prefixes de commits (`Partie N (P1)` / `Partie N (P2)`).

| | Personne 1 | Personne 2 |
|---|---|---|
| Role | Data Engineering | Data Analytics |
| Perimetre | Infrastructure, Kafka, Spark, streaming, stockage | Donnees, validation, GraphFrames, GraphX, visualisation |
| Suivi des taches | [docs/personne1/TACHES.md](docs/personne1/TACHES.md) | [docs/personne2/TACHES.md](docs/personne2/TACHES.md) |

## Workflow Git

1. Commits prefixes par partie et par role : `Partie N (P1): ...` ou `Partie N (P2): ...`.
2. Le code partage est fusionne dans `main` apres relecture de l'autre membre.
3. Schemas, noms de colonnes et chemins MinIO sont definis ensemble (voir `docs/`).
4. Tests unitaires : `pip install -r requirements-dev.txt && pytest` (execute aussi par la CI GitHub Actions).

## Lancement

```bash
cd docker
cp .env.example .env     # puis remplacer les CHANGER_MOI (obligatoire) ; si 9000/9001 sont pris : MINIO_API_PORT=9010, MINIO_CONSOLE_PORT=9011
docker compose -f docker-compose.yml -f docker-compose.storage.yml up -d --build
bash ../tests/check_storage.sh      # 7 controles (MinIO, bucket lake, Jupyter, Spark)
```

Interfaces : Spark Master http://localhost:8080 - Jupyter http://localhost:8888 - MinIO (console) selon `.env`.

## Versions compatibles

| Composant | Version |
|---|---|
| Spark / PySpark | 3.5.3 (Scala 2.12) |
| Python (Master, Workers, Jupyter) | 3.11 |
| Kafka | 3.8.0 (mode KRaft) |
| Delta Lake | 3.2 |
| GraphFrames | 0.10.0 |
| hadoop-aws (S3A) | 3.3.4 |
| MinIO | image Chainguard |

## Documentation

- [Partie 1 - Environnement](docs/partie1_environnement.md)
- [Schema des donnees](docs/schema_donnees.md)
- [Cluster : DAG, stages, RDD](docs/partie_cluster_dag.md)
- Parties 4 a 6 (streaming, Delta Lake, graphes) : voir [le rapport du jalon 2](docs/rapport_jalon2.pdf), les docstrings de `pipeline/` et `graphframes/`, et les preuves de `reports/`
- [Rapport de mini-projet (PDF)](docs/Rapport_Mini_Projet_PEDALI.pdf)
- [Scenario de soutenance](docs/soutenance_demo.md)

## Jalon 1 (Parties 1 a 3)

Donnees au format du sujet (voir [schema](docs/schema_donnees.md)) ; rapport : [docs/rapport_jalon1.pdf](docs/rapport_jalon1.pdf).

```bash
python data/generate_stations.py && python producer/producer.py --mode file --n 50000
bash scripts/load_history.sh                       # historique -> s3a://lake/bronze/history/
# notebooks a executer dans Jupyter (http://localhost:8888) : 01, 02, 02b, 03, 03b
```

## Jalon 2 (Parties 4 a 6)

```bash
# Partie 4 : streaming Kafka (console, JSON Bronze, comptages, watermark) - le producteur envoie en parallele
python producer/producer.py --mode kafka --bootstrap kafka:9092 --n 50000 --limit 9000 --rate 150     # dans Jupyter
python pipeline/part4_streaming.py --seconds 100
python tests/check_watermark.py                    # evenement en retard de 15 min
# Partie 5 : pipeline Bronze / Silver / Gold (Delta) et test d'arret / reprise
python pipeline/medallion.py --seconds 300
python tests/check_pipeline_restart.py             # ~10 min : arret, 2 min de production, reprise
# Partie 6 : graphes
python graphframes/graph_analysis.py               # GraphFrames + exports (s3a://lake/gold/graph_export, graph_analysis)
bash scripts/run_graphx.sh                         # GraphX (Scala) dans spark-shell
python graphframes/plot_network.py Marrakech Casablanca
```

Rapport : [docs/rapport_jalon2.pdf](docs/rapport_jalon2.pdf).

## Preuves (dossier `reports/`)

| Livrable | Fichier |
|---|---|
| Jalon 1 : explain(True), validation, DAG des RDD | `jalon1_*.txt`, `rdd_dag_stages.txt` |
| Partie 4 : sink console, JSON Bronze, watermark | `streaming_part4_console.txt`, `streaming_part4_bronze_minio.txt`, `streaming_watermark_demo.txt` |
| Partie 5 : couches Bronze / Silver / Gold dans MinIO | `pipeline_minio_layers.txt` |
| Partie 5 : DESCRIBE HISTORY du Gold, extraits Silver et Gold | `pipeline_gold_evidence.txt` |
| Partie 5 : `kafka-consumer-groups.sh --describe` | `kafka_consumer_groups.txt` |
| Partie 5 : arret / reprise sans perte ni doublon | `pipeline_restart_output.txt`, `pipeline_full_run_progress.txt` |
| Partie 6 : GraphFrames, GraphX, comparaison, exports | `graphframes_output.txt`, `graphx_output.txt`, `graph_comparison.txt`, `graph_analysis_minio.txt` |
| Partie 6 : cartes du reseau | `screenshots/jalon2_reseau_marrakech.png`, `screenshots/jalon2_reseau_casablanca.png` |
