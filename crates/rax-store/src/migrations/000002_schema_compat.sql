-- Earliest supported binary migration version. Raise this when a later
-- migration removes or changes schema used by older servers.
CREATE TABLE schema_compat (
    only_row boolean PRIMARY KEY DEFAULT true CHECK (only_row),
    min_binary_version bigint NOT NULL
);
INSERT INTO schema_compat (min_binary_version) VALUES (1);
