-- Day 1 schema: a simple task queue.
DROP TABLE IF EXISTS processed;
DROP TABLE IF EXISTS tasks;

CREATE TABLE tasks (
    id          BIGSERIAL   PRIMARY KEY,              -- 1, 2, 3 ... given by Postgres
    payload     JSONB       NOT NULL,                 -- the work to do, as JSON
    status      TEXT        NOT NULL DEFAULT 'pending',   -- pending | running | done
    claimed_by  TEXT,                                 -- which worker took it
    created_at  TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- makes "find the next pending task" fast, even with millions of rows
CREATE INDEX tasks_pending ON tasks (id) WHERE status = 'pending';

-- one row EVERY time a worker processes a task: lets us catch duplicates
CREATE TABLE processed (
    task_id  BIGINT      NOT NULL,
    worker   TEXT        NOT NULL,
    at       TIMESTAMPTZ NOT NULL DEFAULT now()
);