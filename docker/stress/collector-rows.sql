-- The log in the order in which it was written, which is the order that the
-- checkpoint counts. Only the alias of a generated statement leaves the source.
SELECT ROUND(UNIX_TIMESTAMP(event_time) * 1000000),
       IF(command_type = 'Query' AND CONVERT(argument USING latin1) REGEXP '^UPDATE orders AS [rx]_[0-9]+ ',
          SUBSTRING_INDEX(SUBSTRING(CONVERT(argument USING latin1), 18), ' ', 1), '-'),
       IF(user_host LIKE 'auditflow\_agent[%', 'agent', 'other')
FROM mysql.general_log;
