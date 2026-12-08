# Non-URL image support workplan

Status: required image normalization implemented; optional Cupboard extension remains unimplemented.

Implementation uses the dependency-free `datauri` package (https://github.com/eclecticiq/python-data-uri) for data-URI parsing, existing `lxml` for SVG parsing, and standard-library URL/Base64 helpers. One normalizer covers item cleanup and the three image URL-resolution call sites. Raster data receives encoding validation, not full image decoding. Focused regression coverage is in `tests/test_image_normalization.py`; legacy `tests/test_raw_collector.py` calls the removed `_run_raw_collector()` method and already fails before these changes.

Validation: `.venv/bin/python -m pytest tests/test_image_normalization.py tests/test_normalize.py -q --disable-warnings --maxfail=3` passed all 181 tests. `graphify update .` completed; its existing SQL extraction remains limited by the missing optional `tree_sitter_sql` dependency.

Support raw SVG and embedded PNG/JPEG/WebP while retaining the existing `image_url` string field. Convert raw SVG to an image data URI; preserve existing image data URIs and ordinary image URLs. A data URI carries the image itself and requires no hosted URL. Binary files/bytes must first be encoded with their image MIME type; bare Base64 without a MIME type is outside this plan.

## Original blockers

- `datacollectors/normalize.py`: `cleanup_item()` treats `IMAGE_URL` as a generic URL. `cleanup_url()` lowercases the entire value, corrupting Base64 and potentially SVG content, URL paths, and signed query strings.
- `datacollectors/apicollectors.py` and `datacollectors/scrapers.py`: image-specific `full_url()` calls use `urljoin()`, which interprets raw SVG as a relative URL.
- `pybeansack/models.py` and `pybeansack/pgsack.sql`: the existing optional string / unrestricted `VARCHAR` already permit image payloads; Beansack needs no schema migration.
- `pycupboard/models.py`: the active `Sip` model has no `image_url` field, so Cupboard drops it. Supporting Cupboard is a separate, optional extension below.

## Required sequence

1. `datacollectors/normalize.py`:
   - Add `normalize_image(value, base_url=None)`. Parse and recognize SVG documents, including valid XML-prefixed SVG; encode raw SVG as UTF-8 Base64 with MIME type `image/svg+xml`.
   - Validate supported image data URIs and return accepted values without changing payload case. Resolve relative image URLs against a supplied page/feed URL; preserve URL path and query case.
   - Remove `IMAGE_URL` from the generic URL-cleanup loop. Normalize it separately in `cleanup_item()` without changing article/publisher URL normalization.
   - Illustrative logic; SVG detection and data-URI validation helpers still need implementation:

     ```python
     from base64 import b64encode

     def normalize_image(value, base_url=None):
         if not value or not value.strip():
             return None
         value = value.strip()
         if is_svg_document(value):
             encoded = b64encode(value.encode("utf-8")).decode("ascii")
             return f"data:image/svg+xml;base64,{encoded}"
         if value.lower().startswith("data:image/"):
             return validate_image_data_uri(value)  # retain payload case
         return urljoin(base_url, value) if base_url else value
     ```

   - Define invalid-input behavior consistently: return `None` for malformed SVG/image data URIs without failing collection of the article. Do not let rejected inline payloads fall through to relative-URL handling.
   - Pro: preserves embedded payloads and case-sensitive image URLs through repeated cleanup.
   - Con: requires SVG/data-URI validation; embedded payloads increase cache and database record size.

2. `datacollectors/apicollectors.py`, `datacollectors/scrapers.py`:
   - Replace image-specific `full_url()` calls in `_build_rss_item()`, `_get_metadata()`, and `WebCrawler.scrape_beans()` with the shared image normalizer, using each call's existing page/feed base URL.
   - Example replacement:

     ```python
     item[IMAGE_URL] = normalize_image(image_value, page_url)
     ```

   - Keep `full_url()` for other fields. Existing raw-record processing already calls `cleanup_item()`, so it receives the new normalization there.
   - Pro: prevents inline SVG from becoming a malformed website URL across the identified ingestion paths.
   - Con: every image-assignment path must consistently use the helper.

3. `tests/test_normalize.py`, `tests/test_raw_collector.py`, RSS/scraper regression coverage:
   - Test raw SVG conversion and decode the resulting data URI to verify the original markup, including `viewBox` and mixed-case text.
   - Test existing Base64 and percent-encoded image data URIs, empty/malformed inputs, relative images, mixed-case URL paths, signed queries, and repeated normalization.
   - Exercise raw collection/cache round trips and RSS/scraper image handling. Update the existing raw-collector expectation that turns `Image.png` into `image.png`.
   - Example acceptance checks:

     ```python
     assert normalize_image(data_uri) == data_uri
     assert normalize_image(svg).startswith("data:image/svg+xml;base64,")
     assert normalize_image(normalize_image(svg)) == normalize_image(svg)
     assert normalize_image("/Images/Hero.svg", "https://example.com/a") == (
         "https://example.com/Images/Hero.svg"
     )
     ```

   - Pro: verifies payload preservation through actual ingestion boundaries.
   - Con: existing image-normalization expectations must change.

4. `pybeansack/models.py`, `datacollectors/DATAFIELDS.md`, `datacollectors/README.md`:
   - Describe the retained `image_url` field as an image URL or image data URI, with raw SVG accepted and converted during ingestion.
   - Example field description:

     ```python
     image_url: Optional[str] = Field(
         default=None, description="Featured image URL or image data URI."
     )
     ```

   - Pro: documents the expanded contract without a Beansack schema migration or field rename.
   - Con: the historical `image_url` name now covers embedded content too.

## Optional: preserve images in Cupboard

5. `pycupboard/models.py`, `pycupboard/pgcupboard.py`, an existing-table migration under `factory/`:
   - Add `image_url: Optional[str] = None` to `Sip`.
   - Add `image_url TEXT` to new-table initialization and migrate existing tables explicitly; `CREATE TABLE IF NOT EXISTS` alone will not add the column.
   - Include `image_url` in `SIP_COLUMNS`, importing `IMAGE_URL` explicitly where needed. Verify `CupboardPorter._prep_events()` and query round trips retain it.
   - Migration example:

     ```sql
     ALTER TABLE sips ADD COLUMN IF NOT EXISTS image_url TEXT;
     ```

   - Pro: Cupboard retains the same image representation as Beansack.
   - Con: requires a database migration and downstream consumer verification.

## Completion checks

- Run focused normalization, raw-collection, RSS/scraper, and storage/model checks using the project's configured Python environment.
- If implementing the optional Cupboard extension, verify existing-database migration and insert/query round trips.
- Verify downstream consumers accept image data URIs; this repository does not establish frontend display support. Encoding raw SVG is not sanitization, and consumers should not inject it as unsanitized HTML.
- Existing lowercased/corrupted payloads require recollection from the original source; normalization changes cannot reconstruct lost case.
- After implementation changes, run `graphify update .` as required by `AGENTS.md`.
