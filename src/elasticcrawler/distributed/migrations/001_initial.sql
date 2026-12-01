CREATE TABLE ec.runs (
    run_id text PRIMARY KEY,
    schema_version integer NOT NULL CHECK (schema_version = 1),
    seed_urls jsonb NOT NULL CHECK (jsonb_typeof(seed_urls) = 'array'),
    config jsonb NOT NULL CHECK (jsonb_typeof(config) = 'object'),
    config_digest text NOT NULL CHECK (config_digest ~ '^[0-9a-f]{64}$'),
    code_revision text NOT NULL,
    status text NOT NULL CHECK (status IN (
        'initializing', 'running', 'completed', 'completed_with_failures', 'limited', 'cancelled', 'error'
    )),
    started_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    finished_at timestamptz
);

-- The outcome row is also the unique publication intent for this logical task.
-- On recovery its discoveries are read from the committed source edges.
CREATE TABLE ec.outbox (
    run_id text NOT NULL REFERENCES ec.runs(run_id),
    task_id text NOT NULL CHECK (task_id ~ '^[0-9a-f]{64}$'),
    canonical_url text NOT NULL,
    depth integer NOT NULL CHECK (depth >= 0),
    failed boolean NOT NULL,
    created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    published_at timestamptz,
    PRIMARY KEY (run_id, task_id),
    UNIQUE (run_id, canonical_url),
    UNIQUE (run_id, task_id, failed),
    CHECK (NOT failed OR published_at IS NOT NULL)
);
CREATE INDEX outbox_unpublished ON ec.outbox (run_id, task_id) WHERE published_at IS NULL;

CREATE TABLE ec.pages (
    run_id text NOT NULL,
    canonical_url text NOT NULL,
    task_id text NOT NULL,
    failed boolean NOT NULL DEFAULT false CHECK (NOT failed),
    requested_url text NOT NULL,
    effective_url text NOT NULL,
    status integer NOT NULL CHECK (status BETWEEN 200 AND 299),
    content_type text NOT NULL,
    body_bytes integer NOT NULL CHECK (body_bytes >= 0),
    body_sha256 text NOT NULL CHECK (body_sha256 ~ '^[0-9a-f]{64}$'),
    parse_status text NOT NULL CHECK (parse_status = 'ok'),
    depth integer NOT NULL CHECK (depth >= 0),
    fetch_attempts integer NOT NULL CHECK (fetch_attempts >= 0),
    fetch_seconds double precision NOT NULL CHECK (fetch_seconds >= 0),
    parse_seconds double precision NOT NULL CHECK (parse_seconds >= 0),
    fetcher text NOT NULL,
    parser text NOT NULL,
    recorded_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (run_id, canonical_url),
    UNIQUE (run_id, task_id),
    FOREIGN KEY (run_id, task_id, failed) REFERENCES ec.outbox (run_id, task_id, failed)
);

CREATE TABLE ec.edges (
    run_id text NOT NULL,
    source_url text NOT NULL,
    destination_url text NOT NULL,
    PRIMARY KEY (run_id, source_url, destination_url),
    FOREIGN KEY (run_id, source_url) REFERENCES ec.pages (run_id, canonical_url)
);

CREATE TABLE ec.failures (
    run_id text NOT NULL,
    canonical_url text NOT NULL,
    task_id text NOT NULL,
    failed boolean NOT NULL DEFAULT true CHECK (failed),
    requested_url text NOT NULL,
    effective_url text NOT NULL,
    status integer,
    error text NOT NULL,
    detail text,
    depth integer NOT NULL CHECK (depth >= 0),
    fetch_attempts integer NOT NULL CHECK (fetch_attempts >= 0),
    fetch_seconds double precision NOT NULL CHECK (fetch_seconds >= 0),
    fetcher text NOT NULL,
    parser text NOT NULL,
    recorded_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (run_id, canonical_url),
    UNIQUE (run_id, task_id),
    FOREIGN KEY (run_id, task_id, failed) REFERENCES ec.outbox (run_id, task_id, failed)
);
