-- Nullable without a default so that adding the column does not rewrite the table. Rows staged
-- before this migration, or by metastores running an older version, keep a NULL value, so readers
-- must fall back to `split_metadata_json`.
ALTER TABLE splits ADD COLUMN IF NOT EXISTS doc_mapping_uid VARCHAR(26);
