-- Tables analytiques pour Spam Filtering
-- Base : warehouse

\connect warehouse

CREATE TABLE IF NOT EXISTS gold_spam_daily_sender (
    event_date DATE NOT NULL,
    sender TEXT NOT NULL,
    nb_messages BIGINT NOT NULL,
    nb_spam BIGINT NOT NULL,
    taux_spam DOUBLE PRECISION,
    computed_at TIMESTAMPTZ,
    PRIMARY KEY (event_date, sender)
);

CREATE TABLE IF NOT EXISTS gold_model_metrics (
    run_id TEXT PRIMARY KEY,
    model_version TEXT,
    algo TEXT,
    created_at TIMESTAMPTZ,
    n_train BIGINT,
    n_test BIGINT,
    accuracy DOUBLE PRECISION,
    precision_spam DOUBLE PRECISION,
    recall_spam DOUBLE PRECISION,
    f1_spam DOUBLE PRECISION,
    auc DOUBLE PRECISION,
    is_promoted BOOLEAN
);

CREATE TABLE IF NOT EXISTS data_quality_checks (
    checked_at TIMESTAMPTZ,
    check_name TEXT,
    status TEXT,
    detail TEXT
);
