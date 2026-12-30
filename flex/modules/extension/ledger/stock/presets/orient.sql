-- @name: orient
-- @description: Orientation for the Ledger: an index of coding sessions, read first as each entry's 2-3 sentence description, by when the work happened.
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
       'Read the index through ledger_entries (cell_id, session_id, kind, message_time, description): descriptions first, then open a landmark for its message or a summary for its account and messages. Compose directly against annotations and annotation_history for everything else.' AS detail
UNION ALL
SELECT 'fts', 'available',
       'FTS5 over notes: chunks_fts JOIN _raw_chunks r ON r.rowid = chunks_fts.rowid JOIN ledger_entries n ON n.annotation_id = r.id WHERE chunks_fts MATCH :term.'
UNION ALL
SELECT 'semantic', CASE WHEN (SELECT value FROM _meta WHERE key = 'embed') = 'true' THEN 'available' ELSE 'unavailable' END,
       'vec_ops() finds notes by what they are about, once they have their vectors, some minutes after they are written. FTS5 and SQL find them at once.'
UNION ALL
SELECT 'revisions', 'available',
       'annotation_history contains prior snapshots and the current annotation.'
UNION ALL
SELECT 'mutations', 'available',
       '@save writes the notes on a session, checked first. INSERT, UPDATE, and DELETE on the annotations relation work too; Ledger preserves revisions and FTS. A note carries its target session and message time from the insert itself (INSERT ... SELECT from the target database; see the Ledger skill).';

-- @query: shape
SELECT
    SUM(kind = 'landmark') AS landmarks,
    SUM(kind = 'summary') AS summaries,
    COUNT(DISTINCT session_id) AS sessions,
    COUNT(DISTINCT cell_id) AS target_cells,
    SUM(NOT time_resolved) AS not_yet_placed_in_time,
    datetime(MIN(CASE WHEN time_resolved THEN message_ts END), 'unixepoch') AS first_message,
    datetime(MAX(CASE WHEN time_resolved THEN message_ts END), 'unixepoch') AS last_message,
    (SELECT COUNT(*) FROM annotation_revisions) AS prior_revisions
FROM ledger_entries;

-- @query: target_cells
SELECT
    cell_id,
    SUM(kind = 'landmark') AS landmarks,
    SUM(kind = 'summary') AS summaries,
    COUNT(DISTINCT session_id) AS sessions,
    datetime(MAX(CASE WHEN time_resolved THEN message_ts END), 'unixepoch') AS last_message
FROM ledger_entries
GROUP BY cell_id
ORDER BY landmarks + summaries DESC, cell_id;

-- @query: last_14_days
SELECT
    date(message_ts, 'unixepoch') AS day,
    SUM(kind = 'landmark') AS landmarks,
    SUM(kind = 'summary') AS summaries,
    COUNT(DISTINCT session_id) AS sessions
FROM ledger_entries
WHERE message_ts >= unixepoch('now', '-14 days')
GROUP BY day
ORDER BY day DESC;

-- @query: query_contract
SELECT 'the index of the last 7 days of work, descriptions first' AS purpose,
       'SELECT session_id, message_time, kind, description FROM ledger_entries WHERE message_ts >= unixepoch(''now'',''-7 days'') ORDER BY session_id, message_ts' AS sql
UNION ALL
SELECT 'one session in order',
       'SELECT message_time, kind, description FROM ledger_entries WHERE cell_id = :cell_id AND session_id = :session_id ORDER BY message_ts, target_chunk_id'
UNION ALL
SELECT 'keyword plus SQL',
       'SELECT n.session_id, n.message_time, n.note FROM chunks_fts JOIN _raw_chunks r ON r.rowid = chunks_fts.rowid JOIN ledger_entries n ON n.annotation_id = r.id WHERE chunks_fts MATCH :term ORDER BY n.message_ts'
UNION ALL
SELECT 'when notes were written (only when that is the question)',
       'SELECT annotation_id, datetime(written_at,''unixepoch'') FROM ledger_entries WHERE written_at >= unixepoch(''now'',''-1 day'')'
UNION ALL
SELECT 'version history',
       'SELECT * FROM annotation_history WHERE annotation_id = :annotation_id ORDER BY revision'
UNION ALL
SELECT 'exact target coordinate',
       'SELECT target_cell_id, target_chunk_id, target_source_id FROM annotations WHERE annotation_id = :annotation_id';

-- @query: mutation_contract
SELECT 'add' AS operation,
       'FLEXSQL_DATABASES=ledger,<target database>: INSERT INTO annotations(note,target_cell_id,target_chunk_id,target_end_chunk_id,target_source_id,target_time) SELECT :note,:target_cell_id,c.id,:end_id,s.source_id,c.timestamp FROM <target database>._raw_chunks c JOIN <target database>._edges_source s ON s.chunk_id = c.id WHERE c.id = :start_id' AS sql
UNION ALL
SELECT 'revise',
       'UPDATE annotations SET note=:note WHERE annotation_id=:annotation_id AND current_revision=:expected_revision'
UNION ALL
SELECT 'remove',
       'DELETE FROM annotations WHERE annotation_id=:annotation_id AND current_revision=:expected_revision';

-- @query: presets
-- Stored presets, then the Ledger's query files, read from the folder named by _meta.presets_dir:
-- each file tagged "-- @database: ledger" is listed from its own header (@name, @abstract or @description,
-- @overview, @params). Run a file with: flexsql -header -column <path> key=value.
SELECT * FROM (
SELECT name, description, '' AS overview, params, 'stored' AS source FROM _presets
UNION ALL
SELECT (SELECT CASE WHEN instr(x, char(10) || '-- @name: ') > 0 THEN trim(substr(x, instr(x, char(10) || '-- @name: ') + 11, instr(substr(x, instr(x, char(10) || '-- @name: ') + 11) || char(10), char(10)) - 1)) END), coalesce((SELECT CASE WHEN instr(x, char(10) || '-- @abstract: ') > 0 THEN trim(substr(x, instr(x, char(10) || '-- @abstract: ') + 15, instr(substr(x, instr(x, char(10) || '-- @abstract: ') + 15) || char(10), char(10)) - 1)) END), (SELECT CASE WHEN instr(x, char(10) || '-- @description: ') > 0 THEN trim(substr(x, instr(x, char(10) || '-- @description: ') + 18, instr(substr(x, instr(x, char(10) || '-- @description: ') + 18) || char(10), char(10)) - 1)) END), ''), coalesce((SELECT CASE WHEN instr(x, char(10) || '-- @overview: ') > 0 THEN trim(substr(x, instr(x, char(10) || '-- @overview: ') + 15, instr(substr(x, instr(x, char(10) || '-- @overview: ') + 15) || char(10), char(10)) - 1)) END), ''),
       coalesce((SELECT CASE WHEN instr(x, char(10) || '-- @params: ') > 0 THEN trim(substr(x, instr(x, char(10) || '-- @params: ') + 13, instr(substr(x, instr(x, char(10) || '-- @params: ') + 13) || char(10), char(10)) - 1)) END), ''), path
FROM (SELECT name AS path, char(10) || CAST(readfile(name) AS TEXT) AS x
      FROM fsdir(coalesce((SELECT value FROM _meta WHERE key = 'presets_dir'), '/dev/null'))
      WHERE name LIKE '%.sql')
WHERE instr(x, char(10) || '-- @database: ledger') > 0 OR instr(x, char(10) || '-- @cell: ledger') > 0
)
ORDER BY source <> 'stored', name;
