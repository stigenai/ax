-- Resources are stored as protojson documents. Only the columns needed to
-- address and order them are broken out, so adding fields to the API does not
-- require a schema change. saved_at changes on every Save of a workspace,
-- gateway, or model, but only when a task is first saved, and never on status
-- updates; lists are ordered by it, newest first.

CREATE TABLE IF NOT EXISTS tasks (
    atespace text        NOT NULL,
    name     text        NOT NULL,
    data     jsonb       NOT NULL,
    saved_at timestamptz NOT NULL,
    PRIMARY KEY (atespace, name)
);
-- The claim of a task for a snapshot. NULL means free. This statement must stay
-- before the task indexes: a later, stronger table lock in the same transaction
-- can deadlock with a task write from another replica.
ALTER TABLE tasks ADD COLUMN IF NOT EXISTS snapshot_reservation jsonb;
CREATE INDEX IF NOT EXISTS tasks_saved_at_idx ON tasks (saved_at DESC, atespace, name);
CREATE INDEX IF NOT EXISTS tasks_atespace_saved_at_idx ON tasks (atespace, saved_at DESC, name);
CREATE INDEX IF NOT EXISTS tasks_workspace_idx
    ON tasks (atespace, (data #>> '{spec,workspace,name}'), saved_at DESC, name)
    WHERE (data #>> '{spec,workspace,name}') IS NOT NULL;
CREATE INDEX IF NOT EXISTS tasks_gateway_idx
    ON tasks (atespace, (data #>> '{spec,gateway,name}'), saved_at DESC, name)
    WHERE (data #>> '{spec,gateway,name}') IS NOT NULL;

-- One row for each ordinary operation on a task name that is not proven complete.
-- There is no foreign key: a row exists before a create and after a delete. All
-- code uses the tasks table before this one, so a schema start cannot deadlock
-- with a task write.
CREATE TABLE IF NOT EXISTS task_operations (
    atespace   text        NOT NULL,
    name       text        NOT NULL,
    token      text        NOT NULL,
    absent     boolean     NOT NULL,
    task_uid   text        NOT NULL,
    phase      text        NOT NULL CHECK (phase IN ('admitted', 'dispatched')),
    current    boolean     NOT NULL,
    started_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (atespace, name, token)
);
CREATE UNIQUE INDEX IF NOT EXISTS task_operations_current_idx ON task_operations (atespace, name) WHERE current;

-- One row for each claimed tag. A terminal row stays after task deletion.
-- All code uses the tasks table before this one.
CREATE TABLE IF NOT EXISTS snapshot_operations (
    atespace           text NOT NULL,
    tag_name           text NOT NULL,
    task_name          text NOT NULL,
    task_uid           text NOT NULL,
    operation_id       text NOT NULL,
    actor_uid          text NOT NULL,
    template_atespace  text NOT NULL,
    template_name      text NOT NULL,
    template_uid       text NOT NULL,
    phase              text NOT NULL,
    actor_name         text NOT NULL,
    suspend_attempt_id text NOT NULL,
    create_attempt_id  text NOT NULL,
    tag_uid            text NOT NULL,
    PRIMARY KEY (atespace, tag_name),
    CHECK ('' <> ALL (ARRAY[atespace, tag_name, task_name, task_uid, operation_id, actor_uid,
        template_atespace, template_name, template_uid, actor_name])),
    CHECK ((tag_uid <> '') = (phase = 'succeeded')),
    CHECK (CASE phase
        WHEN 'suspend_intent' THEN suspend_attempt_id = '' AND create_attempt_id = ''
        WHEN 'suspend_dispatched' THEN suspend_attempt_id <> '' AND create_attempt_id = ''
        WHEN 'suspended' THEN create_attempt_id = ''
        WHEN 'create_dispatched' THEN create_attempt_id <> ''
        WHEN 'succeeded' THEN create_attempt_id <> ''
        ELSE phase = 'failed'
    END)
);

CREATE TABLE IF NOT EXISTS workspaces (
    atespace text        NOT NULL,
    name     text        NOT NULL,
    data     jsonb       NOT NULL,
    saved_at timestamptz NOT NULL,
    PRIMARY KEY (atespace, name)
);
CREATE INDEX IF NOT EXISTS workspaces_atespace_saved_at_idx ON workspaces (atespace, saved_at DESC, name);

CREATE TABLE IF NOT EXISTS gateways (
    atespace text        NOT NULL,
    name     text        NOT NULL,
    data     jsonb       NOT NULL,
    saved_at timestamptz NOT NULL,
    PRIMARY KEY (atespace, name)
);
CREATE INDEX IF NOT EXISTS gateways_atespace_saved_at_idx ON gateways (atespace, saved_at DESC, name);

CREATE TABLE IF NOT EXISTS models (
    atespace text        NOT NULL,
    name     text        NOT NULL,
    data     jsonb       NOT NULL,
    saved_at timestamptz NOT NULL,
    PRIMARY KEY (atespace, name)
);
CREATE INDEX IF NOT EXISTS models_atespace_saved_at_idx ON models (atespace, saved_at DESC, name);

-- Leases backing the distributed Locker. Multiple shared ('S') leases may
-- coexist for the same key, whereas an exclusive ('X') lease requires no other
-- active leases for that key. Rows whose expires_at has passed are treated as
-- free and cleaned up on subsequent acquisitions.
CREATE TABLE IF NOT EXISTS locks (
    key        text        NOT NULL,
    token      text        NOT NULL,
    mode       text        NOT NULL DEFAULT 'X' CHECK (mode IN ('S', 'X')),
    expires_at timestamptz NOT NULL,
    PRIMARY KEY (key, token)
);
ALTER TABLE locks ADD COLUMN IF NOT EXISTS mode text NOT NULL DEFAULT 'X' CHECK (mode IN ('S', 'X'));
-- Pre-release in-place upgrade from single-column PRIMARY KEY (key). Stop old
-- pre-RLock ax-server replicas before upgrading so they do not run legacy
-- `INSERT ... ON CONFLICT (key)` after locks_pkey moves to (key, token).
DO $$
BEGIN
    IF EXISTS (
        SELECT 1
        FROM pg_index i
        JOIN pg_class c ON c.oid = i.indrelid
        WHERE c.relname = 'locks' AND i.indisprimary AND i.indnatts = 1
    ) THEN
        ALTER TABLE locks DROP CONSTRAINT locks_pkey;
        ALTER TABLE locks ADD PRIMARY KEY (key, token);
    END IF;
END $$;
