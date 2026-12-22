CREATE TABLE key_daily_usage (
    key_id text NOT NULL REFERENCES api_keys(id),
    utc_day date NOT NULL,
    request_count bigint NOT NULL CHECK (request_count > 0),
    error_count bigint NOT NULL CHECK (error_count BETWEEN 0 AND request_count),
    data_count bigint NOT NULL CHECK (data_count >= 0),
    download_count bigint NOT NULL CHECK (download_count >= 0),
    mcp_count bigint NOT NULL CHECK (mcp_count >= 0),
    CHECK (data_count + download_count + mcp_count = request_count),
    PRIMARY KEY (key_id, utc_day)
);
CREATE INDEX key_daily_usage_by_day ON key_daily_usage(utc_day);

-- The upsert reads the previous totals, so bind it here and grant serving only the ability to increment.
CREATE FUNCTION record_key_usage(request_key text, request_day date, family text, is_error boolean)
RETURNS void LANGUAGE SQL SECURITY DEFINER
SET search_path FROM CURRENT
BEGIN ATOMIC
    INSERT INTO key_daily_usage AS usage (
        key_id, utc_day, request_count, error_count, data_count, download_count, mcp_count
    )
    VALUES (
        request_key, request_day, 1, is_error::integer,
        (family = 'api_data')::integer, (family = 'api_downloads')::integer,
        (family = 'mcp')::integer
    )
    ON CONFLICT (key_id, utc_day) DO UPDATE SET
        request_count = usage.request_count + 1,
        error_count = usage.error_count + EXCLUDED.error_count,
        data_count = usage.data_count + EXCLUDED.data_count,
        download_count = usage.download_count + EXCLUDED.download_count,
        mcp_count = usage.mcp_count + EXCLUDED.mcp_count;
END;
