CREATE TABLE IF NOT EXISTS aliases (
    kind text NOT NULL,
    alias text NOT NULL,
    urn text NOT NULL,
    PRIMARY KEY (kind, alias)
);
CREATE TABLE IF NOT EXISTS reconciliation_queue (
    id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    category text NOT NULL, subject text NOT NULL,
    observed_at timestamptz NOT NULL DEFAULT now(), resolved_at timestamptz
);
ALTER TABLE reconciliation_queue ADD COLUMN IF NOT EXISTS namespace text;
ALTER TABLE reconciliation_queue ADD COLUMN IF NOT EXISTS utc_day date;
ALTER TABLE reconciliation_queue ADD COLUMN IF NOT EXISTS from_urn text;
ALTER TABLE reconciliation_queue ADD COLUMN IF NOT EXISTS edge_type text;
ALTER TABLE reconciliation_queue ADD COLUMN IF NOT EXISTS to_urn text;
ALTER TABLE reconciliation_queue ADD COLUMN IF NOT EXISTS owner text;
ALTER TABLE reconciliation_queue ADD COLUMN IF NOT EXISTS reasons text[];
ALTER TABLE reconciliation_queue ADD COLUMN IF NOT EXISTS catalog_hash text;
ALTER TABLE reconciliation_queue ADD COLUMN IF NOT EXISTS last_observed_at timestamptz;
CREATE UNIQUE INDEX IF NOT EXISTS reconciliation_queue_edge_day
    ON reconciliation_queue(namespace, utc_day, from_urn, edge_type, to_urn)
    WHERE namespace IS NOT NULL;
CREATE TABLE IF NOT EXISTS reconciliation_runs (
    namespace text NOT NULL, utc_day date NOT NULL,
    catalog_hash text NOT NULL, metadata_hash text NOT NULL,
    item_count integer NOT NULL, observed_at timestamptz NOT NULL,
    PRIMARY KEY(namespace, utc_day)
);

