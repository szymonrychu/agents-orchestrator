-- The operator override of the spec_start prompt template (S-251). One row, id fixed at 1; an
-- absent row means the built-in default text applies. The api is the only writer.
CREATE TABLE spec_start_template (
    id smallint PRIMARY KEY CHECK (id = 1),
    template text NOT NULL,
    updated_at timestamptz NOT NULL
);
