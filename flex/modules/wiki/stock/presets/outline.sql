-- @name: outline
-- @description: The sections of one page in order, with their headings, depth and length; read one by its id in sections.
-- @params: page (required)
SELECT id, position, depth, heading, length(content) AS characters
FROM sections WHERE path = :page ORDER BY position;
