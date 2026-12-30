-- @name: orient
-- @description: What this wiki holds and how to ask it.
-- @multi: true

-- @query: about
SELECT (SELECT value FROM _meta WHERE key = 'description') AS description,
       (SELECT value FROM _meta WHERE key = 'source_path') AS folder,
       (SELECT COUNT(*) FROM pages) AS pages,
       (SELECT COUNT(*) FROM sections) AS sections,
       (SELECT datetime(MAX(timestamp), 'unixepoch') FROM pages) AS newest_page_utc,
       CASE (SELECT value FROM _meta WHERE key = 'embed') WHEN 'true' THEN 'by words and by meaning'
            ELSE 'by words only: no vectors' END AS search;

-- @query: relations
SELECT v.name, (SELECT group_concat(name, ', ') FROM pragma_table_info(v.name)) AS columns, v.description
FROM _views v WHERE v.name IN ('pages', 'sections', 'links', 'fields')
ORDER BY CASE v.name WHEN 'pages' THEN 1 WHEN 'sections' THEN 2 WHEN 'links' THEN 3 ELSE 4 END;

-- @query: folders
SELECT CASE WHEN folder = '' THEN '.' WHEN instr(folder, '/') = 0 THEN folder
            ELSE substr(folder, 1, instr(folder, '/') - 1) END AS folder, COUNT(*) AS pages
FROM pages GROUP BY 1 ORDER BY pages DESC, 1 LIMIT 30;

-- @query: front_matter
SELECT field, COUNT(DISTINCT path) AS pages, COUNT(DISTINCT value) AS different_values
FROM fields GROUP BY field ORDER BY pages DESC, field LIMIT 20;

-- @query: tags
SELECT field_value AS tag, COUNT(DISTINCT source_id) AS pages FROM _fields_inline
WHERE field_key = 'tag' GROUP BY 1 ORDER BY pages DESC, 1 LIMIT 20;

-- @query: links
SELECT state, kind, COUNT(*) AS links FROM links GROUP BY state, kind ORDER BY links DESC;

-- @query: most_linked
SELECT to_path AS path, COUNT(DISTINCT from_path) AS pages_linking FROM links
WHERE to_path IS NOT NULL AND to_path <> from_path
GROUP BY to_path ORDER BY pages_linking DESC, path LIMIT 10;

-- @query: saved_queries
SELECT '@' || name AS query, params, description FROM _presets WHERE name <> 'orient' ORDER BY name;
