-- @name: requests
-- @description: Each request to the model, one row, with the model, effort and tokens used; a branched session holds its parent's too, with forkedFrom. Sessions whose lines are not kept whole are missing most of theirs.
-- A reply of several blocks is several lines, and each repeats its request's usage; lines Claude Code copies later carry 0. The line with the most output stands for the request, so tokens can be summed.

DROP VIEW IF EXISTS requests;
CREATE VIEW requests AS
SELECT session_id, line, uuid, timestamp, requestId, model, requestedModel, effort,
       input_tokens, output_tokens, cache_creation_input_tokens, cache_read_input_tokens, usage, forkedFrom, record
FROM (
  SELECT session_id, line, uuid, timestamp,
         json_extract(record,'$.requestId') AS requestId,
         json_extract(record,'$.message.model') AS model,
         json_extract(record,'$.requestedModel') AS requestedModel,
         json_extract(record,'$.effort') AS effort,
         json_extract(record,'$.message.usage.input_tokens') AS input_tokens,
         json_extract(record,'$.message.usage.output_tokens') AS output_tokens,
         json_extract(record,'$.message.usage.cache_creation_input_tokens') AS cache_creation_input_tokens,
         json_extract(record,'$.message.usage.cache_read_input_tokens') AS cache_read_input_tokens,
         json_extract(record,'$.message.usage') AS usage,
         forkedFrom, record,
         row_number() OVER (PARTITION BY session_id, json_extract(record,'$.requestId')
                            ORDER BY json_extract(record,'$.message.usage.output_tokens') DESC, line DESC) AS nth
  FROM entries WHERE type='assistant'
)
WHERE nth = 1 AND requestId IS NOT NULL;
