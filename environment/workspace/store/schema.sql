-- Belfry composite timeline schema (PostgreSQL 16).
-- Inbox is hash-partitioned by user_id (8 partitions) and indexed on the
-- composite partition/bucket key (user_id, time_bucket, post_id).
CREATE TABLE IF NOT EXISTS posts (
    id          bigint PRIMARY KEY,
    author_id   bigint NOT NULL,
    created_at  bigint NOT NULL,
    body        text NOT NULL
);
CREATE TABLE IF NOT EXISTS follows (
    user_id   bigint NOT NULL,
    author_id bigint NOT NULL,
    PRIMARY KEY (user_id, author_id)
);
CREATE INDEX IF NOT EXISTS idx_follows_author ON follows (author_id);
CREATE TABLE IF NOT EXISTS inbox (
    user_id    bigint NOT NULL,
    time_bucket bigint NOT NULL,
    post_id    bigint NOT NULL,
    author_id  bigint NOT NULL,
    created_at bigint NOT NULL,
    PRIMARY KEY (user_id, time_bucket, post_id)
) PARTITION BY HASH (user_id);
DO $$
BEGIN
    FOR i IN 0..7 LOOP
        EXECUTE format('CREATE TABLE IF NOT EXISTS inbox_p%s PARTITION OF inbox FOR VALUES WITH (MODULUS 8, REMAINDER %s)', i, i);
    END LOOP;
END $$;
CREATE INDEX IF NOT EXISTS idx_inbox_bucket ON inbox (user_id, time_bucket DESC, post_id DESC);
CREATE INDEX IF NOT EXISTS idx_inbox_time_bucket ON inbox (time_bucket);

CREATE TABLE IF NOT EXISTS author_outbox (
    author_id  bigint NOT NULL,
    post_id    bigint NOT NULL,
    time_bucket bigint NOT NULL,
    created_at bigint NOT NULL,
    PRIMARY KEY (author_id, post_id)
);
CREATE INDEX IF NOT EXISTS idx_outbox_bucket ON author_outbox (author_id, time_bucket DESC, post_id DESC);

CREATE TABLE IF NOT EXISTS archive (
    user_id    bigint NOT NULL,
    time_bucket bigint NOT NULL,
    post_id    bigint NOT NULL,
    author_id  bigint NOT NULL,
    created_at bigint NOT NULL,
    archived   boolean NOT NULL DEFAULT true,
    PRIMARY KEY (user_id, time_bucket, post_id)
);
CREATE INDEX IF NOT EXISTS idx_archive_bucket ON archive (user_id, time_bucket DESC, post_id DESC);

CREATE TABLE IF NOT EXISTS archive_runs (
    id           bigserial PRIMARY KEY,
    cutoff_bucket bigint NOT NULL,
    moved_rows   bigint NOT NULL,
    finished_at  timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS tombstones (
    post_id bigint PRIMARY KEY
);
