CREATE TABLE IF NOT EXISTS runs (
    id           bigserial PRIMARY KEY,
    dag          text NOT NULL,
    submitted_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    finished_at  timestamptz
);

CREATE TABLE IF NOT EXISTS tasks (
    run_id            bigint NOT NULL REFERENCES runs (id),
    task_id           text NOT NULL,
    state             text NOT NULL CHECK (state IN ('pending', 'ready', 'running', 'done')),
    remaining_parents integer NOT NULL DEFAULT 0,
    weight            integer NOT NULL,
    value             bigint,
    fence             integer NOT NULL DEFAULT 0,
    owner             text,
    lease_until       timestamptz,
    attempts          integer NOT NULL DEFAULT 0,
    ready_at          timestamptz,
    started_at        timestamptz,
    finished_at       timestamptz,
    PRIMARY KEY (run_id, task_id)
);

CREATE TABLE IF NOT EXISTS edges (
    run_id bigint NOT NULL,
    parent text NOT NULL,
    child  text NOT NULL,
    PRIMARY KEY (run_id, parent, child)
);

CREATE TABLE IF NOT EXISTS executions (
    id         bigserial PRIMARY KEY,
    run_id     bigint NOT NULL,
    task_id    text NOT NULL,
    worker     text NOT NULL,
    fence      integer NOT NULL,
    started_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    ended_at   timestamptz,
    outcome    text
);

CREATE INDEX IF NOT EXISTS executions_task_idx ON executions (run_id, task_id);

CREATE TABLE IF NOT EXISTS worker_stats (
    worker  text NOT NULL,
    queries bigint NOT NULL
);
