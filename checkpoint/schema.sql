-- Day 5 schema: a task queue with leases, plus runs (which can now fail) and their saved steps.
DROP TABLE IF EXISTS steps;
DROP TABLE IF EXISTS runs;
DROP TABLE IF EXISTS processed;
DROP TABLE IF EXISTS tasks;

CREATE TABLE tasks (
    id                BIGSERIAL   PRIMARY KEY,                -- 1, 2, 3 ... given by Postgres
    payload           JSONB       NOT NULL,                   -- the work to do, as JSON
    status            TEXT        NOT NULL DEFAULT 'pending', -- pending | running | done
    claimed_by        TEXT,                                   -- which worker has it now
    lease_expires_at  TIMESTAMPTZ,                            -- the worker must finish before this time
    attempts          INT         NOT NULL DEFAULT 0,         -- goes up by 1 on every claim
    created_at        TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- makes "find the next pending task" fast, even with millions of rows
CREATE INDEX tasks_pending ON tasks (id) WHERE status = 'pending';

-- makes "find expired leases" fast for the reaper
CREATE INDEX tasks_leases ON tasks (lease_expires_at) WHERE status = 'running';

-- one row EVERY time a worker finishes a task: lets us catch duplicates
CREATE TABLE processed (
    task_id   BIGINT      NOT NULL,
    worker    TEXT        NOT NULL,
    attempt   INT         NOT NULL,   -- which claim did this work
    accepted  BOOLEAN     NOT NULL,   -- false = the worker was too late, result refused
    at        TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- one row for every workflow run
CREATE TABLE runs (
    id           BIGSERIAL   PRIMARY KEY,
    workflow     TEXT        NOT NULL,                    -- which workflow, e.g. 'report'
    input        JSONB       NOT NULL,                    -- what it was started with
    status       TEXT        NOT NULL DEFAULT 'running',  -- running | done | failed
    output       JSONB,                                   -- the final result
    error        TEXT,                                    -- NEW: why the run failed
    created_at   TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- the journal. One row for every FINISHED step of a run
CREATE TABLE steps (
    run_id       BIGINT      NOT NULL REFERENCES runs (id),
    step_no      INT         NOT NULL,                    -- 1, 2, 3 ... in the order they ran
    name         TEXT        NOT NULL,
    result       JSONB,                                   -- what the step returned
    attempt      INT         NOT NULL,                    -- which claim did it
    finished_at  TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (run_id, step_no)                         -- the same step can never be saved twice
);