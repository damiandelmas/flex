-- @name: missing
-- @description: Links to pages that are not there, with the page each stands on.
-- @params: folder (default: .)
SELECT from_path AS page, text, target, kind FROM links
WHERE state = 'missing'
  AND (rtrim(:folder, '/') IN ('', '.') OR substr(from_path, 1, length(rtrim(:folder, '/')) + 1) = rtrim(:folder, '/') || '/')
ORDER BY from_path, target;
