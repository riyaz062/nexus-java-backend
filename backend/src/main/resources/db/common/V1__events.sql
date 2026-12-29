CREATE TABLE request_result (
 actor text, operation text, key text, fingerprint text NOT NULL,
 result jsonb NOT NULL, created timestamptz DEFAULT now(), PRIMARY KEY(actor,operation,key)
);
CREATE TABLE inbox (id uuid PRIMARY KEY, received timestamptz DEFAULT now());
CREATE TABLE events (
 id uuid PRIMARY KEY, oid uuid NOT NULL, source text NOT NULL,
 seq bigint NOT NULL, kind text NOT NULL, body jsonb NOT NULL,
 recorded timestamptz NOT NULL DEFAULT clock_timestamp(), UNIQUE(oid,source,seq)
);
CREATE INDEX by_order ON events(oid,recorded);
CREATE FUNCTION immutable() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN RAISE EXCEPTION 'immutable history'; END $$;
CREATE TRIGGER immutable_events BEFORE UPDATE OR DELETE OR TRUNCATE ON events
 FOR EACH STATEMENT EXECUTE FUNCTION immutable();
CREATE TABLE outbox (
 pos bigserial PRIMARY KEY, oid uuid NOT NULL, topic text NOT NULL,
 body jsonb NOT NULL, created timestamptz DEFAULT now(), sent timestamptz
);
CREATE INDEX pending ON outbox(pos) WHERE sent IS NULL;
CREATE TABLE faults (
 id uuid PRIMARY KEY, hook text NOT NULL, delay_ms int NOT NULL,
 expires timestamptz NOT NULL, used timestamptz
);
CREATE TABLE quarantine (
 id bigserial PRIMARY KEY, topic text, part int, offset_id bigint, raw text,
 error text, created timestamptz DEFAULT now(), UNIQUE(topic,part,offset_id)
);
