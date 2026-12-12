CREATE TABLE api_keys (
    id text PRIMARY KEY CHECK (id ~ '^[a-zA-Z0-9]{12}$'),
    user_id uuid NOT NULL REFERENCES users(id),
    name text NOT NULL CHECK (name <> ''),
    environment text NOT NULL CHECK (environment IN ('dev', 'live')),
    secret_hash bytea NOT NULL CHECK (octet_length(secret_hash) = 32),
    scopes text[] NOT NULL CHECK (cardinality(scopes) > 0
        AND scopes <@ ARRAY['catalog:read', 'series:read', 'files:read']::text[]
        AND array_position(scopes, NULL) IS NULL),
    requests_per_minute integer NOT NULL DEFAULT 60 CHECK (requests_per_minute > 0),
    requests_per_day integer NOT NULL DEFAULT 10000 CHECK (requests_per_day > 0),
    files_per_hour integer NOT NULL DEFAULT 30 CHECK (files_per_hour > 0),
    created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    expires_at timestamptz NOT NULL CHECK (expires_at > created_at),
    validity_days integer NOT NULL DEFAULT 365 CHECK (validity_days IN (90, 180, 365)),
    CHECK (isfinite(created_at) AND isfinite(expires_at) AND expires_at <= created_at + interval '365 days'),
    revoked_at timestamptz,
    previous_key_id text REFERENCES api_keys(id),
    last_used_at timestamptz
);
CREATE INDEX keys_by_owner ON api_keys(user_id);
CREATE FUNCTION preserve_key_revocation() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF OLD.revoked_at IS NOT NULL AND NEW.revoked_at IS DISTINCT FROM OLD.revoked_at THEN
        RAISE EXCEPTION 'key revocation is permanent' USING ERRCODE = '23514';
    END IF;
    IF NEW.expires_at > OLD.expires_at THEN
        RAISE EXCEPTION 'key expiry cannot increase' USING ERRCODE = '23514';
    END IF;
    RETURN NEW;
END;
$$;
CREATE TRIGGER permanent_key_revocation BEFORE UPDATE ON api_keys
FOR EACH ROW EXECUTE FUNCTION preserve_key_revocation();
CREATE TABLE rate_windows (
    key_id text NOT NULL REFERENCES api_keys(id),
    kind text NOT NULL CHECK (kind IN ('minute', 'day', 'files_hour')),
    window_start timestamptz NOT NULL,
    expires_at timestamptz NOT NULL CHECK (expires_at > window_start),
    request_count bigint NOT NULL CHECK (request_count > 0),
    PRIMARY KEY (key_id, kind, window_start)
);
CREATE INDEX expired_rate_windows ON rate_windows(expires_at);
CREATE TABLE audit_log (
    id uuid PRIMARY KEY,
    actor_id uuid NOT NULL,
    action text NOT NULL CHECK (action ~ '^[a-z][a-z_.]{0,63}$'),
    target_id text NOT NULL CHECK (target_id ~ '^[a-zA-Z0-9]{12}$' OR target_id ~* '^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$'),
    occurred_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    request_id uuid NOT NULL,
    result text NOT NULL CHECK (result IN ('success', 'denied', 'failure'))
);
CREATE INDEX audit_chronology ON audit_log(occurred_at, id);
