# UrgenceNet.ma : pipeline Big Data (EMSI, Ecosysteme Big Data 2)

Pipeline : producer.py -> Kafka -> Spark Structured Streaming -> MinIO (Bronze, Silver, Gold) -> GraphFrames et GraphX.

## Versions

- Spark 3.5.3 (standalone : 1 Master, 2 Workers)
- Scala 2.12.18, Java 17
- Delta Lake 3.2.0 (io.delta:delta-spark_2.12:3.2.0)
- hadoop-aws 3.3.4
- spark-sql-kafka-0-10_2.12:3.5.3
- GraphFrames 0.8.3-spark3.5-s_2.12 (depot https://repos.spark-packages.org)
- Kafka 3.8.1 (KRaft), MinIO

## Demarrage

1. Lancer Docker Desktop.
2. docker compose up -d
3. .\init.ps1 (bucket lake, prefixes, topic urgences avec 3 partitions)
4. Spark Master UI : http://localhost:8080 | MinIO : http://localhost:9001 | Jupyter : http://localhost:8888
## Ordre d'execution

Parties 1 a 5 (notebooks, dossier notebooks/) :
1. 01_cluster.ipynb : SparkSession, S3A, test Parquet
2. rdd_part2a.py : Partie 2 (RDD)
3. 03_dataframes.ipynb : Partie 3 (DataFrames, UDF, explain, Silver historique)
4. 04_streaming.ipynb : Partie 4 (Structured Streaming, watermark)
5. 05_production.ipynb : Partie 5 (Silver, fenetres, Gold Delta)
6. gold_stream.py, silver_resume.py, verify_gold.py : Gold Delta, reprise apres arret, verification

Les scripts se lancent dans le conteneur jupyter :

docker compose exec jupyter spark-submit --master local[2] --conf spark.jars.ivy=/tmp/.ivy --packages org.apache.hadoop:hadoop-aws:3.3.4 /home/jovyan/notebooks/<script>.py

Partie 6 (graphes) :
1. prepare_graph.py : sommets et aretes en Parquet (gold/graph_input/)
2. graphframes_analysis.py et gf_components.py : controles, motifs, degres, composantes (ajouter --repositories https://repos.spark-packages.org --packages graphframes:graphframes:0.8.3-spark3.5-s_2.12,org.apache.hadoop:hadoop-aws:3.3.4)
3. graphx/GraphAnalysis.scala : GraphX (voir ci-dessous)
4. anomalies_1.py : comparaison des degres GraphX / GraphFrames, metriques par etablissement
5. anomalies_2.py : anomalies avec seuils explicites
6. export_subgraph.py puis draw_graph.py : visualisation NetworkX (data/graph_ght_sud.png)

## Lancement de GraphX (Scala)

docker compose exec jupyter spark-shell --master local[2] --driver-memory 2g --conf spark.jars.ivy=/tmp/.ivy --packages org.apache.hadoop:hadoop-aws:3.3.4 -i /home/jovyan/notebooks/GraphAnalysis.scala

## Limites

- Donnees entierement synthetiques, a but pedagogique.
- Les parametres de shuffle (spark.sql.shuffle.partitions=8) sont figes dans les checkpoints.