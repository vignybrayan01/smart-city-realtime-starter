# Smart City – Pipeline de streaming temps réel (starter)

Petit projet “starter” pour une architecture Smart City : **Kafka → PySpark Structured Streaming → S3 (Parquet)**.  
Tout tourne dans **Docker**.

## Stack
- **Kafka + ZooKeeper** (Confluent)
- **Spark** (Bitnami, master + 2 workers)
- **Sortie** : Parquet sur **Amazon S3**  
  (chemins : `s3a://<bucket>/data/<topic>` et `s3a://<bucket>/checkpoints/<topic>`)

## Prérequis
- Docker / Docker Desktop  
- Un bucket S3 existant (ex. `mon-bucket`) et des **AWS credentials** valides

> Crée un fichier `.env` à la racine (même dossier que `docker-compose.yml`) :
> ```env
> AWS_ACCESS_KEY_ID=xxxxx
> AWS_SECRET_ACCESS_KEY=xxxxx
> AWS_DEFAULT_REGION=us-east-1
> ```
> (Ne versionne **jamais** ce fichier.)

## Démarrage rapide

1) **Lancer l’infra** (Kafka, Spark, …)
```bash
docker compose up -d
```

2) **(Optionnel) Créer les topics Kafka** utilisés par le job
```bash
docker compose exec broker kafka-topics --bootstrap-server broker:29092   --create --topic vehicle_data --partitions 1 --replication-factor 1

docker compose exec broker kafka-topics --bootstrap-server broker:29092   --create --topic gps_data --partitions 1 --replication-factor 1

docker compose exec broker kafka-topics --bootstrap-server broker:29092   --create --topic traffic_data --partitions 1 --replication-factor 1

docker compose exec broker kafka-topics --bootstrap-server broker:29092   --create --topic weather_data --partitions 1 --replication-factor 1

docker compose exec broker kafka-topics --bootstrap-server broker:29092   --create --topic emergency_data --partitions 1 --replication-factor 1
```

3) **Démarrer le job Spark** (une fois tous les conteneurs “up”)
```bash
docker compose exec spark-master sh -lc 'PYSPARK_PYTHON=/opt/bitnami/python/bin/python3  /opt/bitnami/spark/bin/spark-submit  --master spark://spark-master:7077  --deploy-mode client  --conf spark.driver.bindAddress=0.0.0.0  --conf spark.driver.host=spark-master  /opt/bitnami/spark/jobs/spark-city.py'
```

- **UI Spark** : http://localhost:9090  
- **Logs du job** : `docker compose logs -f spark-master`

## Où vont les données ?
- Parquet : `s3a://<ton-bucket>/data/<vehicle_data|gps_data|traffic_data|weather_data|emergency_data>`
- Checkpoints : `s3a://<ton-bucket>/checkpoints/<même_nom>`

## Arrêt / Nettoyage
```bash
docker compose down -v
```

## Dépannage rapide
- **NoSuchBucket** : le nom du bucket dans le code/variables est faux.
- **403 / Forbidden** : droits manquants sur le bucket (policy/ACL) ou région S3 incohérente.
- **Variables AWS vides** : vérifie le `.env` (orthographe des clés, emplacement) puis relance avec `docker compose up -d`.
