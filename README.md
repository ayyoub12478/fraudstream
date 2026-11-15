# FraudStream : détection de fraude bancaire en temps réel

Pipeline Big Data de bout en bout réalisé dans le cadre des modules *Big Data Plateformes* et *Big Data Analytics*
(Pr. El Ghali Btihal) : collecte d'un flux de transactions bancaires avec Kafka, stockage dans HDFS, analyses
Spark SQL, modèle Spark ML et prédictions en temps réel.

## Données

| Élément | Valeur |
|---|---|
| Source | [Bank Transaction Fraud Detection Dataset](https://www.kaggle.com/datasets/nafiulislam490/bank-transaction-fraud-detection-dataset) (Kaggle, licence CC0) |
| Volume | 1 000 000 de transactions, 26 colonnes, 198 662 clients, 2020 à 2024 |
| Événement | une transaction, identifiée par `transaction_id`, horodatée par `transaction_date` + `transaction_time` |
| Cible | `is_fraud` (1 = fraude), 5,53 % des transactions |

Le fichier `bank_fraud.csv` n'est pas versionné : le télécharger depuis Kaggle et le placer dans `data/raw/`.

## Plateforme (semaine 1)

| Service | Image | Ressources | Port |
|---|---|---|---|
| Kafka (KRaft) | apache/kafka:3.9.0 | 1 broker, topic `bank-transactions` à 3 partitions | 9092 |
| HDFS | apache/hadoop:3.3.6 | 1 NameNode, 2 DataNodes, réplication 2 | 9870 |
| Spark | apache/spark:3.5.1-python3 + numpy, pandas, pyarrow | 1 master, 2 workers de 1 cœur et 1 Go | 8080, 7077 |

## Démarrage

```powershell
pip install -r requirements.txt
cd infra
copy .env.example .env          # modifier SPARK_UI_PORT si le port 8080 est déjà utilisé
docker compose up -d --build
docker compose run --rm topic-init
cd ..
python ingestion/inspect_data.py
python ingestion/producer.py --limit 1000
python scripts/check_platform.py --spark-pi
```

## Équipe

Ayyoub Essafi, Taha Nadi, Achraf Bouasria et Abderrahmane Taha.
