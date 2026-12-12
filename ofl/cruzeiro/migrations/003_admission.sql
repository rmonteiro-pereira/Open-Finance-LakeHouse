CREATE TABLE admission_state (
    singleton boolean PRIMARY KEY DEFAULT true CHECK (singleton),
    owner_existed boolean NOT NULL DEFAULT false
);
INSERT INTO admission_state(singleton, owner_existed)
SELECT true, EXISTS (SELECT 1 FROM users WHERE role = 'owner');

ALTER TABLE access_requests DROP CONSTRAINT access_requests_reason_check;
UPDATE users SET email = '', name = '', keycloak_subject = gen_random_uuid()::text WHERE status = 'deleted';
UPDATE api_keys SET revoked_at = clock_timestamp()
WHERE revoked_at IS NULL AND user_id IN (SELECT id FROM users WHERE status = 'deleted');
UPDATE access_requests SET reason = '' WHERE user_id IN (SELECT id FROM users WHERE status = 'deleted');
INSERT INTO audit_log(id, actor_id, action, target_id, request_id, result)
SELECT gen_random_uuid(), id, 'account.delete', id::text, gen_random_uuid(), 'success' FROM users WHERE status = 'deleted';

CREATE FUNCTION lock_admission() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    PERFORM pg_advisory_xact_lock(736872916422);
    RETURN NULL;
END;
$$;
CREATE TRIGGER serialize_accounts BEFORE INSERT OR UPDATE OR DELETE ON users
FOR EACH STATEMENT EXECUTE FUNCTION lock_admission();

CREATE FUNCTION preserve_account() RETURNS trigger LANGUAGE plpgsql SECURITY DEFINER SET search_path FROM CURRENT AS $$
BEGIN
    IF TG_OP <> 'INSERT' THEN
        IF OLD.status = 'deleted' THEN
            RAISE EXCEPTION 'deleted account is final' USING ERRCODE = '23514';
        END IF;
        IF OLD.role = 'owner' AND OLD.status = 'active' THEN
            IF TG_OP = 'DELETE' OR NEW.role <> 'owner' OR NEW.status <> 'active' THEN
                IF NOT EXISTS (SELECT 1 FROM users WHERE role = 'owner' AND status = 'active' AND id <> OLD.id) THEN
                    RAISE EXCEPTION 'last active owner must remain' USING ERRCODE = '23514';
                END IF;
            END IF;
        END IF;
    END IF;
    IF TG_OP = 'DELETE' THEN
        RETURN OLD;
    END IF;
    IF NEW.role = 'owner' THEN
        UPDATE admission_state SET owner_existed = true WHERE singleton;
    END IF;
    RETURN NEW;
END;
$$;
CREATE TRIGGER account_integrity BEFORE INSERT OR UPDATE OR DELETE ON users
FOR EACH ROW EXECUTE FUNCTION preserve_account();
ALTER TABLE users ADD CONSTRAINT deleted_person_erased CHECK (status <> 'deleted' OR (email = '' AND name = ''));

CREATE FUNCTION preserve_request_decision() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF TG_OP = 'UPDATE' AND (to_jsonb(NEW) - ARRAY['reason', 'status', 'decided_by', 'decided_at'])
        IS DISTINCT FROM (to_jsonb(OLD) - ARRAY['reason', 'status', 'decided_by', 'decided_at']) THEN
        RAISE EXCEPTION 'request identity is immutable' USING ERRCODE = '23514';
    END IF;
    IF OLD.status <> 'pending' AND (NEW.status, NEW.decided_by, NEW.decided_at)
        IS DISTINCT FROM (OLD.status, OLD.decided_by, OLD.decided_at) THEN
        RAISE EXCEPTION 'request already decided' USING ERRCODE = '23514';
    END IF;
    IF char_length(NEW.reason) > 1000 AND (TG_OP = 'INSERT' OR NEW.reason IS DISTINCT FROM OLD.reason) THEN
        RAISE EXCEPTION 'request reason too long' USING ERRCODE = '23514';
    END IF;
    IF NEW.reason = '' AND NOT EXISTS (SELECT 1 FROM users WHERE id = NEW.user_id AND status = 'deleted') THEN
        RAISE EXCEPTION 'request reason required' USING ERRCODE = '23514';
    END IF;
    RETURN NEW;
END;
$$;
CREATE TRIGGER request_decision_once BEFORE INSERT OR UPDATE ON access_requests
FOR EACH ROW EXECUTE FUNCTION preserve_request_decision();
REVOKE ALL ON admission_state FROM PUBLIC;
REVOKE EXECUTE ON FUNCTION lock_admission(), preserve_account(), preserve_request_decision() FROM PUBLIC;

CREATE FUNCTION preserve_refusal_delete() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF OLD.status <> 'refused' OR OLD.decided_at >= statement_timestamp() - interval '90 days' THEN
        RAISE EXCEPTION 'only old refusals may be deleted' USING ERRCODE = '23514';
    END IF;
    RETURN OLD;
END;
$$;
CREATE TRIGGER refusal_retention BEFORE DELETE ON access_requests
FOR EACH ROW EXECUTE FUNCTION preserve_refusal_delete();
REVOKE EXECUTE ON FUNCTION preserve_refusal_delete() FROM PUBLIC;

ALTER TABLE users ADD COLUMN refusal_subject_hash bytea CHECK (octet_length(refusal_subject_hash) = 32);
ALTER TABLE users ADD CONSTRAINT deleted_subject_erased CHECK (status <> 'deleted' OR refusal_subject_hash IS NULL);
CREATE TABLE refusal_waits (
    subject_hash bytea PRIMARY KEY CHECK (octet_length(subject_hash) = 32),
    can_request_at timestamptz NOT NULL CHECK (isfinite(can_request_at))
);
REVOKE ALL ON refusal_waits FROM PUBLIC;

CREATE OR REPLACE FUNCTION preserve_invite_use() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF (to_jsonb(NEW) - ARRAY['used_at', 'used_by', 'revoked_at', 'email'])
        IS DISTINCT FROM (to_jsonb(OLD) - ARRAY['used_at', 'used_by', 'revoked_at', 'email']) THEN
        RAISE EXCEPTION 'issued invite is immutable' USING ERRCODE = '23514';
    END IF;
    IF NEW.email IS DISTINCT FROM OLD.email AND NOT (
        NEW.email IS NULL AND OLD.email IS NOT NULL AND (
            (OLD.used_by IS NOT NULL AND EXISTS (SELECT 1 FROM users WHERE id = OLD.used_by AND status = 'deleted'))
            OR (OLD.used_at IS NULL AND NEW.revoked_at IS NOT NULL AND pg_trigger_depth() > 1)
        )
    ) THEN
        RAISE EXCEPTION 'invite email may only be erased' USING ERRCODE = '23514';
    END IF;
    IF OLD.revoked_at IS NOT NULL AND NEW.revoked_at IS DISTINCT FROM OLD.revoked_at THEN
        RAISE EXCEPTION 'invite revocation is permanent' USING ERRCODE = '23514';
    END IF;
    IF OLD.used_at IS NOT NULL AND (NEW.used_at IS DISTINCT FROM OLD.used_at OR NEW.used_by IS DISTINCT FROM OLD.used_by) THEN
        RAISE EXCEPTION 'invite already consumed' USING ERRCODE = '23514';
    END IF;
    IF OLD.used_at IS NULL AND NEW.used_at IS NOT NULL
        AND (NEW.revoked_at IS NOT NULL OR OLD.expires_at <= clock_timestamp() OR NEW.email IS DISTINCT FROM OLD.email) THEN
        RAISE EXCEPTION 'invite unavailable' USING ERRCODE = '23514';
    END IF;
    RETURN NEW;
END;
$$;

CREATE OR REPLACE FUNCTION preserve_key_revocation() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF NEW.name IS DISTINCT FROM OLD.name AND NOT (
        NEW.name = 'Deleted account' AND NEW.revoked_at IS NOT NULL
        AND EXISTS (SELECT 1 FROM users WHERE id = OLD.user_id AND status = 'deleted')
    ) THEN
        RAISE EXCEPTION 'key name may only be erased' USING ERRCODE = '23514';
    END IF;
    IF OLD.revoked_at IS NOT NULL AND NEW.revoked_at IS DISTINCT FROM OLD.revoked_at THEN
        RAISE EXCEPTION 'key revocation is permanent' USING ERRCODE = '23514';
    END IF;
    IF NEW.expires_at > OLD.expires_at THEN
        RAISE EXCEPTION 'key expiry cannot increase' USING ERRCODE = '23514';
    END IF;
    RETURN NEW;
END;
$$;

CREATE FUNCTION erase_unused_invites() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF NEW.status = 'deleted' AND OLD.status <> 'deleted' THEN
        UPDATE invites SET email = NULL, revoked_at = coalesce(revoked_at, clock_timestamp())
        WHERE used_at IS NULL AND lower(email) = lower(OLD.email);
    END IF;
    RETURN NEW;
END;
$$;
CREATE TRIGGER account_invite_erasure AFTER UPDATE ON users
FOR EACH ROW EXECUTE FUNCTION erase_unused_invites();
REVOKE EXECUTE ON FUNCTION erase_unused_invites() FROM PUBLIC;

UPDATE api_keys SET name = 'Deleted account' WHERE user_id IN (SELECT id FROM users WHERE status = 'deleted');
UPDATE invites SET email = NULL WHERE used_by IN (SELECT id FROM users WHERE status = 'deleted');
