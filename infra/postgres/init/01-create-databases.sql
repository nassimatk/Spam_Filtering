-- Initialisation PostgreSQL pour Spam Filtering

-- Base de métadonnées Superset
CREATE DATABASE superset;

-- Base analytique Gold
CREATE DATABASE warehouse;

-- La base airflow est déjà créée via POSTGRES_DB.

-- Les droits initiaux sont accordés à l'utilisateur
-- défini par POSTGRES_USER (il15).
