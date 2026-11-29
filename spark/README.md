# spark/ — Traitements Spark (DataFrames, SQL, Streaming, MLlib)

**Propriétaire : Étudiant 3 (E3)** · Tâches de la feuille de route : E3-01 à E3-12

## Mission
Tous les traitements Spark du projet : ingestion Kafka vers Bronze, nettoyage vers Silver, entraînement et promotion du
modèle de détection de spam, classification en continu, indicateurs Gold et contrôles qualité.

## Flux de données
```
Kafka (messages) --stream_bronze--> Bronze (Parquet)
Bronze --bronze_to_silver--> messages_silver (Hudi) --train_model--> models/spam/<version>-<algo>
                                                       --promote_model--> models/spam/latest
Kafka (messages) --stream_classify (modèle latest)--> messages_scored (Hudi)
messages_scored --build_gold--> gold_spam_daily_sender (Hudi) --export--> PostgreSQL
Silver + Scored + Gold --quality_checks--> contrôles OK / FAIL
```

## Fichiers
| Fichier | Rôle | Entrée → sortie | Paramètres |
|---|---|---|---|
| `Dockerfile` | Image commune : Spark 3.4.1 + JAR Hudi, S3A, Kafka, PostgreSQL | — | — |
| `requirements.txt` | Dépendances Python de l'image (`numpy==1.24.4`) | — | — |
| `jobs/features.py` | `clean_text` et pipeline TF-IDF (tokenizer, mots vides, HashingTF, IDF), partagés par l'entraînement et la prédiction | — | — |
| `jobs/stream_bronze.py` | Streaming : copie brute des messages | Kafka → `s3a://bronze/messages` (Parquet, partition `ingest_date`) | `--starting-offsets`, `--trigger-seconds`, `--once` |
| `jobs/bronze_to_silver.py` | Batch : JSON vers colonnes, décodage HTML, normalisation, variables dérivées, dédoublonnage | Bronze → `messages_silver` | `--date` |
| `jobs/train_model.py` | Entraînement, évaluation, sauvegarde et enregistrement des métriques | `messages_silver` → `models/spam/<version>-<algo>` + `gold_model_metrics` | `--algo nb\|lr`, `--version`, `--source silver\|jsonl`, `--data`, `--test-ratio`, `--seed` |
| `jobs/promote_model.py` | Copie le meilleur modèle (F1 spam, puis AUC) vers `latest` | `gold_model_metrics` → `models/spam/latest` | `--run-id`, `--min-gain`, `--dry-run` |
| `jobs/stream_classify.py` | Streaming : classification spam / ham | Kafka + modèle `latest` → `messages_scored` | `--starting-offsets`, `--trigger-seconds`, `--max-offsets`, `--once` |
| `jobs/build_gold.py` | Spark : indicateurs par jour et par expéditeur | `messages_scored` → `gold_spam_daily_sender` (+ PostgreSQL) | `--date`, `--export` |
| `jobs/quality_checks.py` | 10 contrôles sur Silver, Scored et Gold ; code retour 1 si un contrôle échoue | Hudi → console (+ `data_quality_checks`) | `--date`, `--export` |
| `jobs/check_bronze.py`, `jobs/check_scored.py` | Outils de vérification (hors pipeline) | — | — |

Tous les jobs batch sont **idempotents** : les relancer avec les mêmes paramètres ne crée pas de doublons (`upsert` Hudi
d'E2). Les jobs streaming reprennent là où ils se sont arrêtés grâce aux checkpoints (`s3a://checkpoints/...`).

## Commandes
Avec `make` (si disponible) :
```
make up-spark                      # Spark master, worker, client
make bronze-once                   # Kafka -> Bronze
make silver                        # Bronze -> Silver  (option DATE=2026-10-05)
make train ALGO=nb                 # entraîne Naive Bayes  (ALGO=lr : régression logistique)
make train ALGO=lr
make promote                       # meilleur modèle -> latest
make classify-once                 # classe les messages Kafka disponibles
make gold                          # Gold  (options DATE=..., EXPORT=1)
make quality                       # contrôles qualité
make streams-up / make streams-down
```
Sans `make` (PowerShell), chaque job se lance ainsi :
```
docker compose exec spark-client /opt/spark/bin/spark-submit --master spark://spark-master:7077 --conf spark.driver.host=spark-client --conf spark.driver.bindAddress=0.0.0.0 --conf spark.cores.max=1 --conf spark.executor.memory=512m --conf spark.driver.memory=512m /opt/app/jobs/<job>.py [paramètres]
```
Pour lire le résultat sans le bruit de Spark : rediriger vers `logs\<job>.txt`
(`> logs\<job>.txt 2>&1`) puis filtrer avec `Select-String`.

### Premier lancement (ordre)
1. `docker compose up -d --build kafka kafka-init minio minio-init spark-master spark-worker spark-client`
2. `make lake-test` (E2) : Spark ↔ MinIO ↔ Hudi.
3. Remplir Kafka : `docker compose run --rm -e PRODUCER_MODE=backfill producer` (4 127 messages).
4. `bronze-once` → `silver` → `train ALGO=nb` → `train ALGO=lr` → `promote` → `classify-once` → `gold` → `quality`.

### Streaming permanent (démo)
`make streams-up` démarre `spark-stream-bronze`, `spark-stream-classify` (profil `streaming` de `docker-compose.yml`) et le
producteur en mode `live`. `make streams-down` les arrête. Le worker dispose de 3 cœurs : deux sont pris par les streams,
le troisième reste libre pour un job ponctuel (`check-scored`, `quality`).

### Tests
```
docker compose stop spark-stream-bronze spark-stream-classify producer
docker compose cp tests/test_features.py spark-client:/tmp/test_features.py
docker compose exec spark-client /opt/spark/bin/spark-submit --master local[1] --driver-memory 512m /tmp/test_features.py
```

## Pour E4 (Airflow)
- Commande type, à lancer depuis le conteneur Airflow ou l'hôte (décision à confirmer dans un ADR) :
  `docker exec spark-client /opt/spark/bin/spark-submit <options ci-dessus> /opt/app/jobs/<job>.py [paramètres]`
- Quotidien : `bronze_to_silver --date {{ ds }}` puis `build_gold --date {{ ds }} --export`, puis `quality_checks --date {{ ds }} --export`.
- Hebdomadaire : `train_model --algo nb`, `train_model --algo lr`, puis `promote_model`.
- Un échec se traduit par un code retour non nul (`quality_checks` sort avec 1 si un contrôle est FAIL).
- `--export` suppose le service `postgres` (base `warehouse`) dans `docker-compose.yml`.

## Interfaces
Fournit : jobs paramétrables, modèle, Silver / Gold remplis. Reçoit : Kafka (E1), MinIO / Hudi (E2).
Les noms (topic, buckets, tables, DAG) sont dans [`docs/contrat_interface.md`](../docs/contrat_interface.md).

## Notes de l'étudiant
**Décisions**
- Le modèle ne reçoit que `body`. `label` sert de vérité terrain, `sender` n'est jamais une variable : E1 le génère à partir du
  label (le spam vient de 15 numéros), l'utiliser serait une fuite d'information.
- Évaluation par précision, rappel, F1 du spam et AUC : environ 88 % des messages sont des ham, l'exactitude seule est trompeuse.
- Le modèle promu est celui au meilleur F1 spam (départage par AUC). Résultats actuels : Naive Bayes F1 0,86 / AUC 0,97 ;
  régression logistique F1 0,78 / AUC 0,99 (aucun faux positif mais rappel de 0,64 avec le seuil 0,5).
- Bronze garde le JSON tel que reçu ; le décodage HTML (`&lt;#&gt;`) et le dédoublonnage se font en Silver.
- `stream_classify` charge `latest` au démarrage : relancer le job après une promotion.

**Problèmes rencontrés**
- `minio/minio` et `minio/mc` ne sont plus sur Docker Hub : image `scnd/minio-mirror` épinglée, buckets créés avec `amazon/aws-cli`.
- `numpy` absent de l'image (MLlib en a besoin) : épinglé à 1.24.4 car Python 3.8. `pyspark.ml.functions.vector_to_array`
  exige `pandas` : remplacé par une UDF qui lit `probability[1]`.
- AUC = 0,18 avec `rawPrediction` (scores bruts de Naive Bayes dépendants de la longueur) : corrigé avec `probability` (0,97).
- Le moteur Docker s'arrête (erreur 500, « Cannot allocate memory ») quand Kafka, MinIO et deux streams tournent ensemble
  avec 3,7 Go : limiter la mémoire de WSL à 5 Go (`.wslconfig`) et n'activer qu'un stream si besoin.
- Les accents s'affichent mal dans PowerShell (`pr├¬ts`) : sans conséquence, c'est l'encodage de la console.
