-- Runs once on an empty Postgres volume (docker-entrypoint-initdb.d). POSTGRES_DB=labsense.
CREATE DATABASE mlflow;
CREATE DATABASE prefect;

\connect labsense

-- Contract-valid readings. PK = idempotent ingest: re-sent messages (C08) and redeliveries are no-ops.
CREATE TABLE readings (
    moteid      smallint    NOT NULL,
    event_ts    timestamp   NOT NULL,
    epoch       integer     NOT NULL,
    temperature real        NOT NULL,
    humidity    real        NOT NULL,
    light       real,
    voltage     real        NOT NULL,
    msg_id      text        NOT NULL,
    ingested_at timestamptz NOT NULL DEFAULT now(),
    qc_status   text        NOT NULL DEFAULT 'pending' CHECK (qc_status IN ('pending', 'pass', 'quarantine', 'drop')),
    qc_reason   text,
    PRIMARY KEY (moteid, event_ts)
);
CREATE INDEX ON readings (event_ts);

CREATE TABLE dlq (
    msg_id      text PRIMARY KEY,
    reason      text        NOT NULL,
    line        text        NOT NULL,
    received_at timestamptz NOT NULL DEFAULT now()
);

-- Feature names live only in labsense/features.py; stored as one jsonb document per window.
CREATE TABLE features (
    moteid       smallint    NOT NULL,
    window_start timestamp   NOT NULL,
    data         jsonb       NOT NULL,
    computed_at  timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (moteid, window_start)
);

CREATE TABLE predictions (
    moteid        smallint    NOT NULL,
    window_start  timestamp   NOT NULL,
    model_version text        NOT NULL,
    fault_score   real        NOT NULL,
    is_fault      boolean     NOT NULL,
    scored_at     timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (moteid, window_start)
);

CREATE TABLE alerts (
    moteid       smallint    NOT NULL,
    window_start timestamp   NOT NULL,
    fault_score  real        NOT NULL,
    payload      jsonb       NOT NULL,
    delivered    boolean     NOT NULL DEFAULT false,
    created_at   timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (moteid, window_start)
);

CREATE TABLE drift_reports (
    run_at      timestamptz NOT NULL DEFAULT now(),
    window_from timestamp   NOT NULL,
    window_to   timestamp   NOT NULL,
    feature     text        NOT NULL,
    psi         real        NOT NULL,
    ks          real        NOT NULL,
    drifted     boolean     NOT NULL
);

-- Streamer test harness: sessions are replayable, truth_log lists every message the streamer altered.
CREATE TABLE sessions (
    session_id     text PRIMARY KEY,
    seed           integer     NOT NULL,
    start_line     integer     NOT NULL,
    start_event_ts timestamp,
    speedup        real        NOT NULL,
    source         text        NOT NULL,
    sent           integer     NOT NULL DEFAULT 0,
    started_at     timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE truth_log (
    session_id text        NOT NULL,
    msg_id     text,
    scenario   text        NOT NULL,
    kind       text        NOT NULL,
    moteid     smallint,
    event_ts   timestamp,
    original   text,
    injected   text,
    logged_at  timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX ON truth_log (session_id, kind);

-- What the webhook received (alerts and flow failure notices).
CREATE TABLE received (
    id          bigint      GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    kind        text        NOT NULL,
    payload     jsonb       NOT NULL,
    received_at timestamptz NOT NULL DEFAULT now()
);

-- Watermarks of the scheduled flow (data time).
CREATE TABLE pipeline_state (
    key   text PRIMARY KEY,
    value timestamp NOT NULL
);
