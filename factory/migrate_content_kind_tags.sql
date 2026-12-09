-- Apply to the destination Beansack database before enabling subtype-tag writes.
-- Does not rewrite content, classification state, or the existing fts_vector.
-- If legacy tags is a tsvector, first perform the existing FTS migration:
-- factory/rectify_tags_fts.sql. Do not silently coerce it to an array.
DO $$
BEGIN
    IF EXISTS (
        SELECT 1 FROM information_schema.columns
        WHERE table_schema = 'public' AND table_name = 'beans'
          AND column_name = 'tags' AND udt_name <> '_varchar'
    ) THEN
        RAISE EXCEPTION 'beans.tags is not varchar[]; migrate the legacy FTS column before adding subtype tags';
    END IF;
END $$;
ALTER TABLE public.beans ADD COLUMN IF NOT EXISTS tags varchar[];
CREATE INDEX IF NOT EXISTS idx_beans_content_tags ON public.beans USING gin(tags);
