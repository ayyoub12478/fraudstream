# Contributions des membres

Chaque semaine, chaque membre a développé une partie du pipeline et l'a poussée depuis son compte GitHub.
L'intégration, les vérifications et la démonstration de fin de semaine ont été faites ensemble.

| Membre | Semaine 1 : plateforme et données | Semaine 2 : Kafka, HDFS, batch | Semaine 3 : Spark ML | Semaine 4 : streaming et restitution |
|---|---|---|---|---|
| Ayyoub Essafi | Organisation du dépôt, Compose principal, brique Kafka (KRaft, topic à 3 partitions), configuration, README | Archivage Kafka → HDFS en Structured Streaming (bronze, checkpoint, reprise) | Variables de comportement par carte (fenêtres Spark), instantané des profils, étapes de préparation | Base PostgreSQL (schéma, vues), intégration finale de l'infrastructure, README de lancement, compte rendu |
| Taha Nadi | Brique HDFS (NameNode, 2 DataNodes, volumes, réplication 2), compte rendu | Couche silver (règles de rejet, dédoublonnage, profils client et carte sans données personnelles), tests | Découpage temporel, pondération des classes, références simples, script de la semaine | Job de notation en temps réel (modèle chargé au démarrage, écriture idempotente, checkpoint) |
| Achraf Bouasria | Brique Spark (master, 2 workers, image Spark ML), contrôle de la plateforme | Indicateurs Spark SQL de la couche gold | Métriques (matrice de confusion, F1, PR-AUC, seuil), tests, compte rendu | Export des indicateurs et des résultats du modèle vers PostgreSQL, script de la semaine |
| Abderrahmane Taha | Choix et inventaire du jeu de données IBM, producteur Kafka, tests, décisions de cadrage | Enchaînement de la semaine, exécution complète, compte rendu | Entraînement, comparaison de 3 techniques, réglage, sauvegarde et rechargement du modèle | Tableau de bord Streamlit (actualisation automatique) |

## Fichiers par membre

| Membre | Fichiers |
|---|---|
| Ayyoub Essafi | `infra/docker-compose.yml`, `infra/kafka/`, `infra/postgres/`, `infra/.env.example`, `config/`, `ingestion/kafka_to_hdfs.py`, `ml/features.py`, `ml/build_features.py`, `README.md`, `.gitignore`, `requirements.txt` |
| Taha Nadi | `infra/hdfs/`, `batch/silver.py`, `ml/dataset.py`, `streaming/score_stream.py`, `scripts/week3.ps1`, `tests/test_batch.py` |
| Achraf Bouasria | `infra/spark/`, `scripts/check_platform.py`, `batch/kpis.py`, `ml/metrics.py`, `ml/evaluation.py`, `batch/export_to_postgres.py`, `scripts/week4.ps1`, `tests/test_metrics.py` |
| Abderrahmane Taha | `ingestion/inspect_data.py`, `ingestion/producer.py`, `scripts/week2.*`, `ml/train.py`, `dashboard/`, `docs/decisions.md`, `tests/test_ingestion.py`, `tests/conftest.py` |

Comptes rendus : semaine 1 Taha Nadi, semaine 2 Abderrahmane Taha, semaine 3 Achraf Bouasria, semaine 4 Ayyoub Essafi.
