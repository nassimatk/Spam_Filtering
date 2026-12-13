"""Configuration Superset - E4 Spam Filtering."""

import os

SECRET_KEY = os.environ["SUPERSET_SECRET_KEY"]

# Base des metadonnees Superset, distincte du Gold
SQLALCHEMY_DATABASE_URI = (
    "sqlite:////app/superset_home/superset.db"
)

WTF_CSRF_ENABLED = True
ROW_LIMIT = 5000
