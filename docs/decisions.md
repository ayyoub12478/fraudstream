# Décisions de cadrage

| # | Décision | Justification |
|---|---|---|
| D1 | Sujet : détection de fraude par carte bancaire en temps réel | Cas métier clair, étiquettes exploitables. Jeu IBM adopté après la présentation du premier jeu (bank_fraud), dont les signaux de fraude étaient trop faibles |
| D2 | Données : Credit Card Transactions d'IBM (Kaggle, licence Apache 2.0), transactions de 2017 à 2019 | Simulation multi-agents réaliste : historique complet de chaque carte, commerçant, ville, état, catégorie (MCC), mode de paiement, erreurs ; profils client et carte. Données synthétiques : limite à signaler |
| D3 | Volume retenu : 5 168 913 transactions (3 années du fichier de 24,4 M) | Assez pour un traitement distribué, compatible avec un cluster sur un seul poste |
| D4 | Tâche : classification binaire, cible `is_fraud` | Une seule tâche ML ; 0,094 % de fraudes, classe très minoritaire |
| D5 | Événement : une transaction ; identifiant `transaction_id` = rang chronologique ; horodatage = date + heure | La source n'a pas d'identifiant ; un rang chronologique est stable d'un rejeu à l'autre |
| D6 | Clé Kafka : `user_id-card_id` | Les transactions d'une même carte restent ordonnées dans une partition |
| D7 | Découpage temporel : 2017 = historique seul, entraînement 2018, validation 1er semestre 2019, test 2e semestre 2019 | Les variables de comportement ont besoin d'un historique ; le test n'est utilisé qu'une fois |
| D8 | Données personnelles synthétiques (nom, adresse, numéro de carte, CVV) jamais chargées | Minimisation des données, même fictives |
| D9 | Évaluation : matrice de confusion, précision, rappel, F1 et PR-AUC de la classe fraude | Classe minoritaire : l'exactitude seule serait trompeuse |
| D10 | Plateforme : Kafka 3.9.0 (KRaft, 3 partitions), HDFS 3.3.6 (2 DataNodes, réplication 2), Spark 3.5.1 (1 master, 2 workers de 1 cœur et 2 Go), un fichier Compose par brique | Exigences de la fiche, sur un seul poste |
| D11 | Couches HDFS : bronze (événements Kafka bruts, Parquet par mois), référence (profils client et carte), silver (nettoyée, dédoublonnée, enrichie), gold (indicateurs Spark SQL), features (variables de comportement) | Séparer données brutes, données propres, résultats et variables du modèle |
| D12 | Variables de comportement : catégorie jamais utilisée par la carte, lieu jamais visité, montant rapporté à l'habitude de la carte ; calculées avec des fenêtres Spark sur le passé de chaque carte uniquement | C'est ainsi que les banques repèrent une fraude ; aucune information future n'est utilisée |
| D13 | Entraînement sur toutes les fraudes de 2018 et 5 % des transactions légitimes, avec poids de classe ; validation et test complets | 0,1 % de fraudes : échantillonnage pour le temps de calcul, poids pour l'équilibre, mesures dans les conditions réelles |
| D14 | Préparation incluse dans le PipelineModel (SQLTransformer, StringIndexer, OneHotEncoder, VectorAssembler) | Le streaming applique exactement la préparation de l'entraînement |
| D15 | Choix de la technique sur la PR-AUC de validation ; seuil de décision maximisant le F1 sur la validation | Métriques adaptées à une classe très minoritaire ; test utilisé une seule fois |
| D16 | Modèle fraud_v1 : Random Forest (200 arbres, profondeur 12), seuil 0,887 | Meilleure PR-AUC de validation (0,699) après réglage de 8 configurations ; test : rappel 67,9 %, précision 45,8 %, F1 0,547 |
| D17 | Streaming : variables de comportement calculées par jointure avec un instantané des profils de carte (au 30 juin 2019) | Recalculer tout l'historique à chaque transaction serait trop coûteux ; l'instantané se rafraîchit en batch |
| D18 | Restitution : PostgreSQL 16 (prédictions, vues alerts et stream_latency, indicateurs kpi_*, model_metrics) ; tableau de bord Streamlit actualisé toutes les 5 s ; écriture idempotente (ON CONFLICT DO NOTHING) ; job de streaming limité à 1 cœur | Aucun doublon en cas de rejeu ; un worker reste libre pour le batch |
