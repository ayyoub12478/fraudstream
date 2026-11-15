# FraudStream : détection de fraude bancaire en temps réel

Pipeline Big Data de bout en bout réalisé dans le cadre des modules *Big Data Plateformes* et *Big Data Analytics*
(Pr. El Ghali Btihal). Les transactions bancaires sont publiées dans Kafka, archivées dans HDFS, analysées avec
Spark SQL, utilisées pour entraîner un modèle Spark ML, puis notées en temps réel par Spark Structured Streaming.
Les prédictions et les indicateurs sont stockés dans PostgreSQL et affichés dans un tableau de bord Streamlit.

## Données

| Élément | Valeur |
|---|---|
| Source | [Bank Transaction Fraud Detection Dataset](https://www.kaggle.com/datasets/nafiulislam490/bank-transaction-fraud-detection-dataset) (Kaggle, licence CC0) |
| Volume | 1 000 000 de transactions, 26 colonnes, 198 662 clients, 2020 à 2024 |
| Événement | une transaction, identifiée par `transaction_id`, horodatée par `transaction_date` + `transaction_time` |
| Cible | `is_fraud` (1 = fraude), 5,53 % des transactions |
| Tâche ML | classification binaire |

Le fichier `bank_fraud.csv` n'est pas versionné : le télécharger depuis Kaggle et le placer dans `data/raw/`.

## Architecture

```
CSV ──► producteur Python ──► Kafka (bank-transactions, 3 partitions)
                                  │
                ┌─────────────────┴───────────────────┐
                ▼                                     ▼
   Structured Streaming (bronze)        Structured Streaming + modèle fraud_v1
                │                                     │
                ▼                                     ▼
   HDFS : bronze ► silver ► gold ► models      PostgreSQL (predictions, alertes)
                │                                     │
       Spark SQL, Spark ML  ──► PostgreSQL (kpi_*)    ▼
                                              Tableau de bord Streamlit
```

| Service | Image et version | Ressources | Port |
|---|---|---|---|
| Kafka (KRaft) | apache/kafka:3.9.0 | 1 broker, rétention 7 jours | 9092 |
| HDFS | apache/hadoop:3.3.6 | 1 NameNode, 2 DataNodes, réplication 2 | 9870 |
| Spark | apache/spark:3.5.1-python3 + numpy, pandas, pyarrow | 1 master, 2 workers de 1 cœur et 1 Go | 8080, 7077 |
| PostgreSQL | postgres:16.4 | base `fraudstream` | 5432 |
| Tableau de bord | python:3.11-slim + Streamlit 1.39.0 | actualisation toutes les 5 s | 8501 |

## Organisation du dépôt

| Dossier | Contenu |
|---|---|
| `infra/` | `docker-compose.yml` et un fichier par brique (Kafka, HDFS, Spark, PostgreSQL), Dockerfile Spark |
| `ingestion/` | inventaire des données, producteur Kafka, archivage Kafka vers HDFS (bronze) |
| `batch/` | couche silver, indicateurs Spark SQL (gold), export vers PostgreSQL |
| `ml/` | variables, découpage, métriques, entraînement, comparaison et réglage |
| `streaming/` | notation en temps réel et écriture dans PostgreSQL |
| `dashboard/` | tableau de bord Streamlit |
| `scripts/` | contrôle de la plateforme et enchaînement de chaque semaine |
| `tests/` | tests unitaires (pytest) |
| `docs/` | décisions, contributions et comptes rendus hebdomadaires |

## Prérequis

- Docker Desktop avec WSL2, 8 Go de mémoire alloués à Docker et 10 Go d'espace disque libre.
- Python 3.10 ou plus récent sur le poste, pour le producteur et l'inventaire : `pip install -r requirements.txt`.

## Lancement pas à pas

Toutes les commandes `docker compose` s'exécutent depuis `infra/`.

1. **Démarrer la plateforme**
   ```powershell
   cd infra
   copy .env.example .env          # modifier SPARK_UI_PORT si le port 8080 est déjà utilisé
   docker compose up -d --build
   docker compose run --rm topic-init
   python ../scripts/check_platform.py --spark-pi
   ```
2. **Inventorier les données** : `python ingestion/inspect_data.py`
3. **Constituer l'historique** (Kafka, bronze, silver, gold) : `scripts/week2.ps1` (ou `scripts/week2.sh`)
4. **Entraîner le modèle** : `scripts/week3.ps1`
5. **Lancer la notation en temps réel et la restitution** : `scripts/week4.ps1`, puis rejouer des transactions :
   ```powershell
   python ingestion/producer.py --start 2024-12-01 --rate 200
   ```
6. **Ouvrir le tableau de bord** : http://localhost:8501

Interfaces utiles : Spark http://localhost:8080 (ou le port choisi), HDFS http://localhost:9870.

## Tests

```powershell
python -m pytest -q
```

Les tests Spark sont ignorés si PySpark n'est pas installé sur le poste.

## Équipe

Ayyoub Essafi, Taha Nadi, Achraf Bouasria et Abderrahmane Taha. La répartition du travail est détaillée dans
`docs/CONTRIBUTIONS.md`.
