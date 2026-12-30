-- @name: tree
-- @description: The folders under one folder, with the pages directly in each and in all below it.
-- @params: folder (default: .), depth (default: 2)
WITH RECURSIVE up(path, folder, own) AS (
  SELECT path, folder, 1 FROM pages
  UNION ALL
  SELECT path, rtrim(rtrim(folder, replace(folder, '/', '')), '/'), 0 FROM up WHERE folder <> ''
), top AS (
  SELECT CASE WHEN rtrim(:folder, '/') IN ('', '.') THEN '' ELSE rtrim(:folder, '/') END AS folder
), found AS (
  SELECT up.folder, SUM(up.own) AS pages, COUNT(*) AS pages_below_and_here,
         CASE WHEN up.folder = '' THEN 0 ELSE length(up.folder) - length(replace(up.folder, '/', '')) + 1 END
         - CASE WHEN top.folder = '' THEN 0 ELSE length(top.folder) - length(replace(top.folder, '/', '')) + 1 END AS depth
  FROM up JOIN top
  WHERE top.folder = '' OR up.folder = top.folder OR substr(up.folder, 1, length(top.folder) + 1) = top.folder || '/'
  GROUP BY up.folder
)
SELECT CASE folder WHEN '' THEN '.' ELSE folder END AS folder, depth, pages, pages_below_and_here
FROM found WHERE depth <= CAST(:depth AS INTEGER) ORDER BY folder;
