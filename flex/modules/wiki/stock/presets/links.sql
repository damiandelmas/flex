-- @name: links
-- @description: What links to one page, and what that page links to.
-- @params: page (required)
SELECT 'to this page' AS direction, l.from_path AS page, l.text, s.heading AS section, l.anchor, l.state
FROM links l LEFT JOIN sections s ON s.id = l.section_id
WHERE l.to_path = :page AND l.from_path <> :page
UNION ALL
SELECT 'from this page', coalesce(l.to_path, l.target), l.text, s.heading, l.anchor, l.state
FROM links l LEFT JOIN sections s ON s.id = l.section_id
WHERE l.from_path = :page
ORDER BY 1 DESC, 2;
