-- @name: message-index
-- @description: Lists the user and assistant turns of one session in order, each with its opening words and full length, for choosing exact messages to read.
-- @overview: The whole session by default. limit and tail window it from the end or the start, chars sets the preview width, role keeps one speaker, and compact=1 drops the message id and time for a smaller result (the id is the session id, an underscore and line). total_turns and omitted say how much the window left out.
-- @database: claude_code
-- @params: session (required), chars (default: 60), limit (default: 1000), tail (default: 1), role (default: all), compact (default: 0)
--
-- Run: flexsql claude_code "@message-index session=<value> limit=<value>"

WITH t AS (
    SELECT
        line,
        type,
        id,
        datetime(timestamp, 'unixepoch', 'localtime') AS created_at,
        trim(replace(replace(replace(content, char(10), ' '), char(13), ' '), char(9), ' ')) AS flat
    FROM transcript
    WHERE session_id = :session
      AND content_type = 'text'
      AND (
            :role = 'all'
         OR (:role = 'user'      AND type = 'user')
         OR (:role = 'assistant' AND type = 'assistant')
      )
),
n AS (SELECT COUNT(*) AS total FROM t),
w AS (
    SELECT
        t.*,
        ROW_NUMBER() OVER (ORDER BY line DESC) AS from_end,
        ROW_NUMBER() OVER (ORDER BY line ASC)  AS from_start
    FROM t
)
SELECT
    w.line,
    CASE
        WHEN :compact = 1 THEN substr(w.type, 1, 1)
        ELSE w.type
    END                                           AS type,
    substr(w.flat, 1, :chars)                    AS opening,
    length(w.flat)                               AS full_chars,
    CASE WHEN :compact = 1 THEN NULL ELSE w.id END AS id,
    CASE WHEN :compact = 1 THEN NULL ELSE w.created_at END AS created_at,
    n.total                                      AS total_turns,
    max(0, n.total - :limit)                     AS omitted
FROM w, n
WHERE (:tail = 1 AND w.from_end   <= :limit)
   OR (:tail = 0 AND w.from_start <= :limit)
ORDER BY w.line;

