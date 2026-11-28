# Matrice de versions (E2 + E3)

Spark, Hadoop (S3A), Hudi et le connecteur Kafka doivent être **compatibles entre eux**. Les versions ci-dessous sont
celles **proposées** ; elles ne sont « validées » qu'après un test réussi (`lakehouse/test_hudi_minio.py`).

| Composant | Version proposée | Où l'installer | Validé le / par |
|---|---|---|---|
| Spark | 3.4.1 (Scala 2.12, Python 3) | image `apache/spark:3.4.1-python3` (`spark/Dockerfile`, E3) | 2026-11-28 · E2 + E3 |
| Hudi (bundle) | `hudi-spark3.4-bundle_2.12` 0.14.1 | JAR dans `/opt/spark/jars` | 2026-11-28 · E2 + E3 |
| Hadoop AWS (S3A) | `hadoop-aws` 3.3.4 | JAR dans `/opt/spark/jars` | 2026-11-28 · E2 + E3 |
| AWS SDK | `aws-java-sdk-bundle` 1.12.262 | JAR dans `/opt/spark/jars` | 2026-11-28 · E2 + E3 |
| Connecteur Kafka pour Spark | `spark-sql-kafka-0-10_2.12` 3.4.1 + `spark-token-provider-kafka-0-10_2.12` 3.4.1 | JAR | à valider avec `stream_bronze` (E3) |
| Client Kafka | `kafka-clients` 3.3.2, `commons-pool2` 2.11.1 | JAR | à valider avec `stream_bronze` (E3) |
| Pilote JDBC PostgreSQL | `postgresql` 42.7.3 | JAR | à valider avec `gold_export` |
| Kafka | `apache/kafka:3.7.0` (KRaft) | `docker-compose.yml` (E1) | |
| MinIO | `minio/minio:latest` (testé avec `RELEASE.2025-09-07T16-13-09Z`) → **épingler cette version** | `docker-compose.yml` (E2) | 2026-11-28 · E2 |
| PostgreSQL | 16 | `docker-compose.yml` | à valider quand le service existera |

Les JAR sont téléchargés depuis Maven Central (`https://repo1.maven.org/maven2/…`) et copiés dans l'image Spark (Dockerfile d'E3).
**Règle :** une montée de version se fait dans une pull request dédiée, après un nouveau passage du test.

**Piège résolu :** les JAR téléchargés par `ADD` sont créés en `600` (root seul). Le Dockerfile doit contenir
`RUN chmod 644 /opt/spark/jars/*.jar` **avant** `USER spark`, sinon Spark ne trouve ni Hudi ni S3A (`ClassNotFoundException`).

## Réglages Spark nécessaires (déjà dans `lakehouse/spark_conf.py`)
- S3A : `endpoint`, clés d'accès, **`path.style.access=true`** (obligatoire avec MinIO), SSL désactivé.
- Hudi : `KryoSerializer`, `HoodieSparkSessionExtension`, `HoodieCatalog`, `HoodieSparkKryoRegistrar`.

## Résultat du test (`make lake-test`, 2026-11-28)
Parquet sur MinIO, écriture Hudi, upsert (une seule ligne, valeur la plus récente) : tous `[OK]`.