# Décisions de cadrage

| # | Décision | Justification |
|---|---|---|
| D1 | Sujet : détection de fraude bancaire en temps réel | Cas métier clair, étiquettes exploitables. Sujet et données validés par l'enseignante |
| D2 | Données : Bank Transaction Fraud Detection Dataset (Kaggle, 2026, licence CC0) | 1 000 000 de transactions, 26 colonnes, 2020 à 2024 ; variables de comportement, de lieu, d'appareil et de sécurité utiles à la détection. Données synthétiques : limite à signaler |
| D3 | Tâche : classification binaire, cible `is_fraud` | Une seule tâche ML ; 5,53 % de fraudes, classe minoritaire |
| D4 | Événement : une transaction, identifiant `transaction_id`, horodatage `transaction_date` + `transaction_time` | Identifiant unique et horodatage à la minute fournis par la source |
| D5 | Clé Kafka : `customer_id` | Les transactions d'un même client restent ordonnées dans une partition |
| D6 | Découpage temporel : entraînement 2020-2022, validation 2023, test 2024 | Pas de mélange aléatoire ; le test n'est utilisé qu'une fois |
| D7 | Variables exclues : `is_fraud` (cible), `fraud_type` (connu seulement après enquête), identifiants, `city` | `city` ne correspond pas au pays dans 90 % des lignes : colonne générée au hasard par la source |
| D8 | Évaluation : matrice de confusion, précision, rappel, F1 et PR-AUC de la classe fraude | Classe minoritaire : l'exactitude seule serait trompeuse |
| D9 | Plateforme : Kafka 3.9.0 (KRaft, 3 partitions), HDFS 3.3.6 (2 DataNodes, réplication 2), Spark 3.5.1 (1 master, 2 workers de 1 cœur et 1 Go) | Exigences de la fiche, sur un seul poste |
| D10 | Organisation de l'infrastructure : un fichier Compose par brique, réunis par `include` | Chaque membre fait évoluer sa brique sans conflit |
| D11 | Couches HDFS : bronze (événements Kafka bruts, Parquet par mois), silver (nettoyée, dédoublonnée), gold (indicateurs Spark SQL) | Séparer les données brutes, les données propres et les résultats |
| D12 | Archivage en Structured Streaming avec checkpoint HDFS et lots de 250 000 messages au plus | Reprise sans doublon après un arrêt ; mémoire limitée des workers |
| D13 | Déséquilibre traité par pondération des classes, calculée sur l'entraînement | Aucune transaction supprimée ; validation et test gardent leur proportion réelle |
| D14 | Préparation incluse dans le PipelineModel (SQLTransformer, StringIndexer, OneHotEncoder, VectorAssembler) | Le streaming applique exactement la préparation de l'entraînement |
| D15 | Choix de la technique sur la PR-AUC de validation ; seuil de décision maximisant le F1 sur la validation | Métriques adaptées à une classe minoritaire ; test utilisé une seule fois |
| D16 | Modèle fraud_v1 : Random Forest (100 arbres, profondeur 8, au moins 20 transactions par feuille), seuil 0,583 | Meilleure PR-AUC de validation après réglage de 8 configurations |
| D17 | Restitution : PostgreSQL 16 (prédictions, vues alerts et stream_latency, indicateurs kpi_*, model_metrics) ; tableau de bord Streamlit actualisé toutes les 5 s | Base relationnelle simple, requêtes SQL directes depuis le tableau de bord |
| D18 | Écriture idempotente des prédictions : table de transit puis INSERT … ON CONFLICT DO NOTHING ; job de streaming limité à 1 cœur | Aucun doublon en cas de rejeu ; un worker reste libre pour le batch |