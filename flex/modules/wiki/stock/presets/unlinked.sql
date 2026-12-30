-- @name: unlinked
-- @description: Pages that no other page links to.
-- @params: folder (default: .)
SELECT path, title FROM pages
WHERE path NOT IN (SELECT to_path FROM links WHERE to_path IS NOT NULL AND to_path <> from_path)
  AND (rtrim(:folder, '/') IN ('', '.') OR substr(path, 1, length(rtrim(:folder, '/')) + 1) = rtrim(:folder, '/') || '/')
ORDER BY path;
