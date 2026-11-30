.DEFAULT_GOAL := help
COMPOSE ?= docker compose
.PHONY: help init build up down clean logs ps lint data up-ingestion spam-burst up-lake lake-test lake-demo
.PHONY: help init build up down clean logs ps lint data up-ingestion spam-burst up-lake lake-test lake-demo \
	up-spark bronze-once silver train promote classify-once gold quality streams-up streams-down check-bronze check-scored
help: ## Affiche cette aide
	@awk 'BEGIN {FS = ":.*##"} /^[a-zA-Z_-]+:.*##/ {printf "  %-12s %s\n", $$1, $$2}' $(MAKEFILE_LIST)

init: ## Crée .env à partir de .env.example
	@test -f .env || cp .env.example .env

build: init ## Construit les images
	@$(COMPOSE) build

up: init ## Lance toute la plateforme
	@$(COMPOSE) up -d --build

down: ## Arrête la plateforme
	@$(COMPOSE) down

clean: ## Arrête et supprime les volumes
	@$(COMPOSE) down -v

logs: ## Journaux : make logs SERVICE=kafka
	@$(COMPOSE) logs -f --tail=100 $(SERVICE)

ps: ## État des services
	@$(COMPOSE) ps

lint: ## Vérifie le style Python
	@ruff check .

# ---- E1 : Ingestion Kafka -------------------------------------------
data: ## Prépare train.jsonl / live.jsonl (E1)
	@$(COMPOSE) build producer
	@$(COMPOSE) run --rm --no-deps --entrypoint python producer prepare_data.py

up-ingestion: init ## Kafka + producteur (E1)
	@$(COMPOSE) up -d --build kafka kafka-init kafka-ui producer

spam-burst: ## Pic de spam pour la démo (E1)
	@$(COMPOSE) run --rm --no-deps --entrypoint python producer producer.py --scenario spam_burst

# ---- E2 : Lakehouse -------------------------------------------------
SPARK_SUBMIT_E2 = /opt/spark/bin/spark-submit --master spark://spark-master:7077 \
  --conf spark.driver.host=spark-client --conf spark.driver.bindAddress=0.0.0.0 \
  --conf spark.cores.max=1 --conf spark.executor.memory=512m --conf spark.driver.memory=512m

up-lake: init ## E2 : MinIO + buckets (console : http://localhost:9001)
	@$(COMPOSE) up -d minio minio-init

lake-test: ## E2 : test Spark <-> MinIO <-> Hudi (nécessite le service spark-client d'E3)
	@$(COMPOSE) exec spark-client $(SPARK_SUBMIT_E2) /opt/app/lakehouse/test_hudi_minio.py

lake-demo: ## E2 : démonstration Hudi (upsert, time travel, incrémental)
	@$(COMPOSE) exec spark-client $(SPARK_SUBMIT_E2) /opt/app/lakehouse/demo_hudi.py

# ---- E3 : Spark -----------------------------------------------------
# Paramètres optionnels : DATE=2026-10-05  ALGO=nb|lr  VERSION=v1  EXPORT=1
ALGO ?= nb
SPARK_RUN = $(COMPOSE) exec spark-client $(SPARK_SUBMIT_E2)

up-spark: init ## E3 : Spark master, worker et client
	@$(COMPOSE) up -d --build spark-master spark-worker spark-client

bronze-once: ## E3 : Kafka vers Bronze (traite le disponible puis s'arrête)
	@$(SPARK_RUN) /opt/app/jobs/stream_bronze.py --once

silver: ## E3 : Bronze vers Silver (option DATE=AAAA-MM-JJ)
	@$(SPARK_RUN) /opt/app/jobs/bronze_to_silver.py $(if $(DATE),--date $(DATE))

train: ## E3 : entraîne un modèle (ALGO=nb|lr, option VERSION=...)
	@$(SPARK_RUN) /opt/app/jobs/train_model.py --algo $(ALGO) $(if $(VERSION),--version $(VERSION))

promote: ## E3 : promeut le meilleur modèle vers latest
	@$(SPARK_RUN) /opt/app/jobs/promote_model.py

classify-once: ## E3 : classe les messages Kafka disponibles puis s'arrête
	@$(SPARK_RUN) /opt/app/jobs/stream_classify.py --once

gold: ## E3 : calcule le Gold (options DATE=..., EXPORT=1 pour PostgreSQL)
	@$(SPARK_RUN) /opt/app/jobs/build_gold.py $(if $(DATE),--date $(DATE)) $(if $(EXPORT),--export)

quality: ## E3 : contrôles qualité, code retour 1 si échec (options DATE, EXPORT)
	@$(SPARK_RUN) /opt/app/jobs/quality_checks.py $(if $(DATE),--date $(DATE)) $(if $(EXPORT),--export)

streams-up: ## E3 : streaming permanent (Bronze + classification) et producteur
	@$(COMPOSE) up -d spark-stream-bronze spark-stream-classify producer

streams-down: ## E3 : arrête le streaming et le producteur
	@$(COMPOSE) stop producer spark-stream-bronze spark-stream-classify

check-bronze: ## E3 : compte les messages de la zone Bronze
	@$(SPARK_RUN) /opt/app/jobs/check_bronze.py

check-scored: ## E3 : compte les messages classés et affiche la matrice de confusion
	@$(SPARK_RUN) /opt/app/jobs/check_scored.py

# TODO : E4 ajoute ses raccourcis ci-dessous


