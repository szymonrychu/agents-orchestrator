-- Artifacts (S-219): versioned single-file HTML documents per project, written by agents (and
-- later users) through the orchestrator, which is the only writer. Insert only: a new version is a
-- new row. They outlive their session (session_id is set to NULL when it goes).
CREATE TABLE artifacts (
    project text NOT NULL REFERENCES projects (slug),
    name text NOT NULL CHECK (name ~ '^[a-z0-9][a-z0-9-]{0,62}$'),
    version integer NOT NULL CHECK (version >= 1),
    body text NOT NULL,
    sha256 text NOT NULL,
    size integer NOT NULL,
    created_by text NOT NULL CHECK (created_by IN ('agent', 'user')),
    session_id uuid REFERENCES sessions (id) ON DELETE SET NULL,
    created_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (project, name, version)
);
