-- Day 2 schema: a task queue with leases.
DROP TABLE IF EXISTS processed;
DROP TABLE IF EXISTS tasks;

CREATE TABLE tasks (
    id                BIGSERIAL   PRIMARY KEY,                -- 1, 2, 3 ... given by Postgres
    payload           JSONB       NOT NULL,                   -- the work to do, as JSON
    status            TEXT        NOT NULL DEFAULT 'pending', -- pending | running | done
    claimed_by        TEXT,                                   -- which worker has it now
    lease_expires_at  TIMESTAMPTZ,                            -- NEW: the worker must finish before this time
    attempts          INT         NOT NULL DEFAULT 0,         -- NEW: goes up by 1 on every claim
    created_at        TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- makes "find the next pending task" fast, even with millions of rows
CREATE INDEX tasks_pending ON tasks (id) WHERE status = 'pending';

-- NEW: makes "find expired leases" fast for the reaper
CREATE INDEX tasks_leases ON tasks (lease_expires_at) WHERE status = 'running';

-- one row EVERY time a worker finishes a task: lets us catch duplicates
CREATE TABLE processed (
    task_id   BIGINT      NOT NULL,
    worker    TEXT        NOT NULL,
    attempt   INT         NOT NULL,   -- NEW: which claim did this work
    accepted  BOOLEAN     NOT NULL,   -- NEW: false = the worker was too late, result refused
    at        TIMESTAMPTZ NOT NULL DEFAULT now()
);