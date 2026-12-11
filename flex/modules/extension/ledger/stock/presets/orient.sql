-- @name: orient
-- @description: Orientation for the Ledger: notes and ranges attached to messages of coding sessions, read by when the work happened.
-- @multi: true

-- @query: about
SELECT key, value
FROM _meta
WHERE key IN (
    'cell_type', 'description', 'schema', 'ledger_schema_version',
    'ledger_presets_version', 'embed', 'lifecycle'
)
ORDER BY key;

-- @query: capabilities
SELECT 'sql' AS capability, 'available' AS status,
       'Read notes through ledger_notes (cell_id, session_id, kind, message_time, note). Compose directly against annotations and annotation_history for everything else.' AS detail
UNION ALL
SELECT 'fts', 'available',
       'FTS5 over notes: chunks_fts JOIN _raw_chunks r ON r.rowid = chunks_fts.rowid JOIN ledger_notes n ON n.annotation_id = r.id WHERE chunks_fts MATCH :term.'
UNION ALL
SELECT 'semantic', 'unavailable',
       'Ledger does not embed commentary; use FTS5 and relational SQL.'
UNION ALL
SELECT 'revisions', 'available',
       'annotation_history contains prior snapshots and the current annotation.'
UNION ALL
SELECT 'index', 'available',
       '@index derives a compact map, node, lineage, neighborhood, and relations over a materialized self.'
WHERE EXISTS (SELECT 1 FROM _presets WHERE name = 'index')
UNION ALL
SELECT 'mutations', 'available',
       'INSERT, UPDATE, and DELETE the annotations relation directly; Ledger preserves revisions and FTS. A note carries its target session and message time from the insert itself (INSERT ... SELECT from the target cell; see the Ledger skill).';

-- @query: shape
SELECT
    SUM(kind = 'note') AS notes,
    SUM(kind = 'range') AS ranges,
    COUNT(DISTINCT session_id) AS sessions,
    COUNT(DISTINCT cell_id) AS target_cells,
    SUM(NOT time_resolved) AS not_yet_placed_in_time,
    datetime(MIN(CASE WHEN time_resolved THEN message_ts END), 'unixepoch') AS first_message,
    datetime(MAX(CASE WHEN time_resolved THEN message_ts END), 'unixepoch') AS last_message,
    (SELECT COUNT(*) FROM annotation_revisions) AS prior_revisions
FROM ledger_notes;

-- @query: target_cells
SELECT
    cell_id,
    SUM(kind = 'note') AS notes,
    SUM(kind = 'range') AS ranges,
    COUNT(DISTINCT session_id) AS sessions,
    datetime(MAX(CASE WHEN time_resolved THEN message_ts END), 'unixepoch') AS last_message
FROM ledger_notes
GROUP BY cell_id
ORDER BY notes + ranges DESC, cell_id;

-- @query: last_14_days
SELECT
    date(message_ts, 'unixepoch') AS day,
    SUM(kind = 'note') AS notes,
    SUM(kind = 'range') AS ranges,
    COUNT(DISTINCT session_id) AS sessions
FROM ledger_notes
WHERE message_ts >= unixepoch('now', '-14 days')
GROUP BY day
ORDER BY day DESC;

-- @query: query_contract
SELECT 'notes about the last 7 days of work' AS purpose,
       'SELECT session_id, message_time, note FROM ledger_notes WHERE kind = ''note'' AND message_ts >= unixepoch(''now'',''-7 days'') ORDER BY message_ts' AS sql
UNION ALL
SELECT 'one session in order',
       'SELECT message_time, kind, note FROM ledger_notes WHERE cell_id = :cell_id AND session_id = :session_id ORDER BY message_ts, target_chunk_id'
UNION ALL
SELECT 'keyword plus SQL',
       'SELECT n.session_id, n.message_time, n.note FROM chunks_fts JOIN _raw_chunks r ON r.rowid = chunks_fts.rowid JOIN ledger_notes n ON n.annotation_id = r.id WHERE chunks_fts MATCH :term ORDER BY n.message_ts'
UNION ALL
SELECT 'when notes were written (only when that is the question)',
       'SELECT annotation_id, datetime(written_at,''unixepoch'') FROM ledger_notes WHERE written_at >= unixepoch(''now'',''-1 day'')'
UNION ALL
SELECT 'version history',
       'SELECT * FROM annotation_history WHERE annotation_id = :annotation_id ORDER BY revision'
UNION ALL
SELECT 'exact target coordinate',
       'SELECT target_cell_id, target_chunk_id, target_source_id FROM annotations WHERE annotation_id = :annotation_id'
UNION ALL
SELECT 'navigate current self',
       '@index'
WHERE EXISTS (SELECT 1 FROM _presets WHERE name = 'index')
UNION ALL
SELECT 'continuity recovery',
       '@hydrate returns complete compact lineage plus budgeted newest full evidence; its terminal row carries the receipt and executable next query for optional older bodies'
WHERE EXISTS (SELECT 1 FROM _presets WHERE name = 'hydrate');

-- @query: mutation_contract
SELECT 'add' AS operation,
       'INSERT INTO annotations(annotation_id,note,target_cell_id,target_chunk_id,hall,weight,author_provider,author_session_id,author_source) VALUES(:annotation_id,:note,:target_cell_id,:target_chunk_id,:hall,:weight,:author_provider,:author_session_id,:author_source) RETURNING annotation_id,target_cell_id,target_chunk_id' AS sql
UNION ALL
SELECT 'revise',
       'UPDATE annotations SET note=:note,hall=:hall,weight=:weight,author_provider=:author_provider,author_session_id=:author_session_id,author_source=:author_source WHERE target_cell_id=:target_cell_id AND target_chunk_id=:target_chunk_id AND target_end_chunk_id IS NULL RETURNING annotation_id'
UNION ALL
SELECT 'remove',
       'DELETE FROM annotations WHERE target_cell_id=:target_cell_id AND target_chunk_id=:target_chunk_id AND target_end_chunk_id IS NULL RETURNING annotation_id,target_cell_id,target_chunk_id';

-- @query: presets
SELECT name, description, params FROM _presets ORDER BY name;
