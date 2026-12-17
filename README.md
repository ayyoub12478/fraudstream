# FraudStream : détection de fraude par carte bancaire en temps réel

Pipeline Big Data de bout en bout réalisé dans le cadre des modules *Big Data Plateformes* et *Big Data Analytics*
(Pr. El Ghali Btihal). Les transactions par carte sont publiées dans Kafka, archivées dans HDFS, analysées avec
Spark SQL et comparées à l'historique de chaque carte. Un modèle Spark ML entraîné sur ces variables note chaque
nouvelle transaction en temps réel avec Spark Structured Streaming. Les prédictions et les indicateurs sont stockés
dans PostgreSQL et affichés dans un tableau de bord Streamlit.

## Données

| Élément | Valeur |
|---|---|
| Source | [Credit Card Transactions](https://www.kaggle.com/datasets/ealtman2019/credit-card-transactions), IBM (simulation multi-agents), licence Apache 2.0 |
| Fichiers | `transactions.csv` (2017 à 2019 extraits du fichier complet de 24,4 M de lignes), `users.csv` (2 000 clients), `cards.csv` (6 146 cartes) |
| Volume utilisé | 5 168 913 transactions, 1 598 clients actifs, 4 236 cartes |
| Événement | une transaction par carte, horodatée à la minute ; identifiant `transaction_id` attribué par ordre chronologique |
| Cible | `is_fraud` : 4 833 fraudes (0,094 %) |
| Tâche ML | classification binaire |

Les fichiers de données ne sont pas versionnés : télécharger le jeu sur Kaggle, extraire les années 2017 à 2019 de
`credit_card_transactions-ibm_v2.csv` dans `data/raw/transactions.csv`, et copier `sd254_users.csv` et
`sd254_cards.csv` en `data/raw/users.csv` et `data/raw/cards.csv`. Les données personnelles synthétiques (nom,
adresse, numéro de carte, CVV) ne sont jamais chargées dans le pipeline.

## Architecture

```
CSV ──► producteur Python ──► Kafka (card-transactions, 3 partitions, clé = carte)
                                  │
                ┌─────────────────┴────────────────────────┐
                ▼                                          ▼
   Structured Streaming (bronze)            Structured Streaming + modèle fraud_v1
                │                           (profils client, carte et comportement)
                ▼                                          ▼
   HDFS : bronze ► silver ► features ► models     PostgreSQL (predictions, alertes)
                │                                          │
     Spark SQL (gold), Spark ML ──► PostgreSQL (kpi_*)     ▼
                                                  Tableau de bord Streamlit
```

| Service | Image et version | Ressources | Port |
|---|---|---|---|
| Kafka (KRaft) | apache/kafka:3.9.0 | 1 broker, rétention 7 jours | 9092 |
| HDFS | apache/hadoop:3.3.6 | 1 NameNode, 2 DataNodes, réplication 2 | 9870 |
| Spark | apache/spark:3.5.1-python3 + numpy, pandas, pyarrow | 1 master, 2 workers de 1 cœur et 2 Go | 8080, 7077 |
| PostgreSQL | postgres:16.4 | base `fraudstream` | 5432 |
| Tableau de bord | python:3.11-slim + Streamlit 1.39.0 | actualisation toutes les 5 s | 8501 |

## Organisation du dépôt

| Dossier | Contenu |
|---|---|
| `infra/` | `docker-compose.yml` et un fichier par brique (Kafka, HDFS, Spark, PostgreSQL), Dockerfile Spark |
| `ingestion/` | inventaire des données, producteur Kafka, archivage Kafka vers HDFS (bronze) |
| `batch/` | couche silver (nettoyage et profils), indicateurs Spark SQL (gold), export vers PostgreSQL |
| `ml/` | variables de comportement, découpage, métriques, entraînement, comparaison et réglage |
| `streaming/` | notation en temps réel et écriture dans PostgreSQL |
| `dashboard/` | tableau de bord Streamlit |
| `scripts/` | contrôle de la plateforme et enchaînement de chaque semaine |
| `tests/` | tests unitaires (pytest) |
| `docs/` | décisions, contributions et comptes rendus hebdomadaires |

## Prérequis

- Docker Desktop avec WSL2, 10 Go de mémoire alloués à Docker et 10 Go d'espace disque libre.
- Python 3.10 ou plus récent sur le poste : `pip install -r requirements.txt`.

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
4. **Construire les variables et entraîner le modèle** : `scripts/week3.ps1`
5. **Lancer la notation en temps réel et la restitution** : `scripts/week4.ps1`, puis rejouer des transactions :
   ```powershell
   python ingestion/producer.py --start 2019-12-01 --rate 200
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
