CREATE TABLE followed_series (
    user_id uuid NOT NULL REFERENCES users(id),
    series text NOT NULL,
    created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (user_id, series)
);
CREATE INDEX followed_series_owner_page ON followed_series(user_id, created_at, series);

CREATE TABLE saved_comparisons (
    id uuid PRIMARY KEY,
    user_id uuid NOT NULL REFERENCES users(id),
    name text NOT NULL CHECK (char_length(name) BETWEEN 1 AND 120),
    series text[] NOT NULL CHECK (
        cardinality(series) BETWEEN 1 AND 10
        AND array_position(series, NULL) IS NULL
    ),
    period text NOT NULL CHECK (period IN ('all', '2y', '1y', '6m')),
    mode text NOT NULL CHECK (mode IN ('base_100', 'percent_change')),
    created_at timestamptz NOT NULL DEFAULT clock_timestamp()
);
CREATE INDEX saved_comparisons_owner_page ON saved_comparisons(user_id, created_at, id);

CREATE FUNCTION erase_saved_items() RETURNS trigger LANGUAGE plpgsql SECURITY DEFINER SET search_path FROM CURRENT AS $$
BEGIN
    IF NEW.status = 'deleted' AND OLD.status <> 'deleted' THEN
        DELETE FROM followed_series WHERE user_id = NEW.id;
        DELETE FROM saved_comparisons WHERE user_id = NEW.id;
    END IF;
    RETURN NEW;
END;
$$;
CREATE TRIGGER account_saved_items_erasure AFTER UPDATE ON users
FOR EACH ROW EXECUTE FUNCTION erase_saved_items();
REVOKE EXECUTE ON FUNCTION erase_saved_items() FROM PUBLIC;
