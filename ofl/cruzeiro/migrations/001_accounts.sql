CREATE TABLE users (
    id uuid PRIMARY KEY,
    keycloak_subject text NOT NULL UNIQUE CHECK (keycloak_subject <> ''),
    email text NOT NULL,
    name text NOT NULL,
    role text NOT NULL CHECK (role IN ('reader', 'member', 'owner')),
    status text NOT NULL CHECK (status IN ('pending', 'active', 'suspended', 'refused', 'deleted')),
    created_at timestamptz NOT NULL DEFAULT clock_timestamp()
);
CREATE TABLE access_requests (
    id uuid PRIMARY KEY,
    user_id uuid NOT NULL REFERENCES users(id),
    reason text NOT NULL CHECK (reason <> ''),
    status text NOT NULL DEFAULT 'pending' CHECK (status IN ('pending', 'approved', 'refused')),
    decided_by uuid REFERENCES users(id),
    decided_at timestamptz,
    created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    CHECK ((status = 'pending' AND decided_at IS NULL AND decided_by IS NULL)
        OR (status <> 'pending' AND decided_at IS NOT NULL AND decided_by IS NOT NULL))
);
CREATE UNIQUE INDEX one_pending_request ON access_requests(user_id) WHERE status = 'pending';
CREATE TABLE invites (
    id uuid PRIMARY KEY,
    token_hash bytea NOT NULL UNIQUE CHECK (octet_length(token_hash) = 32),
    role text NOT NULL CHECK (role IN ('reader', 'member')),
    email text,
    created_by uuid NOT NULL REFERENCES users(id),
    created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    expires_at timestamptz NOT NULL,
    used_at timestamptz,
    used_by uuid REFERENCES users(id),
    revoked_at timestamptz,
    CHECK (expires_at > created_at AND expires_at <= created_at + interval '7 days'),
    CHECK ((used_at IS NULL) = (used_by IS NULL))
);
CREATE FUNCTION preserve_invite_use() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF (to_jsonb(NEW) - ARRAY['used_at', 'used_by', 'revoked_at'])
        IS DISTINCT FROM (to_jsonb(OLD) - ARRAY['used_at', 'used_by', 'revoked_at']) THEN
        RAISE EXCEPTION 'issued invite is immutable' USING ERRCODE = '23514';
    END IF;
    IF OLD.revoked_at IS NOT NULL AND NEW.revoked_at IS DISTINCT FROM OLD.revoked_at THEN
        RAISE EXCEPTION 'invite revocation is permanent' USING ERRCODE = '23514';
    END IF;
    IF OLD.used_at IS NOT NULL AND (NEW.used_at IS DISTINCT FROM OLD.used_at OR NEW.used_by IS DISTINCT FROM OLD.used_by) THEN
        RAISE EXCEPTION 'invite already consumed' USING ERRCODE = '23514';
    END IF;
    IF OLD.used_at IS NULL AND NEW.used_at IS NOT NULL
        AND (NEW.revoked_at IS NOT NULL OR OLD.expires_at <= clock_timestamp()) THEN
        RAISE EXCEPTION 'invite unavailable' USING ERRCODE = '23514';
    END IF;
    RETURN NEW;
END;
$$;
CREATE TRIGGER invite_single_use BEFORE UPDATE ON invites
FOR EACH ROW EXECUTE FUNCTION preserve_invite_use();
