-- Minimal structured detail on an audit row: identifiers and role or status names only, never names or e-mails.
-- Rows written before this migration keep a NULL detail.
-- The CHECK is only a backstop for rows written outside the application: AuditDetail already bounds what the application stores.
ALTER TABLE audit_log
    ADD COLUMN detail jsonb CHECK (detail IS NULL OR (jsonb_typeof(detail) = 'object' AND pg_column_size(detail) < 512));
