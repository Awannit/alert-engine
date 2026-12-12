#!/bin/sh
# Checks a database after a crash: it must be intact, and every saved firing
# must have exactly one alert (alert and pair state commit together).
#   ./check-db.sh /path/alerts.db
set -eu
db=${1:?usage: check-db.sh <alerts.db>}
echo "integrity: $(sqlite3 "$db" 'PRAGMA integrity_check;')"
echo "rules: $(sqlite3 "$db" 'SELECT COUNT(*) FROM rules;')  alerts: $(sqlite3 "$db" 'SELECT COUNT(*) FROM alerts;')"
bad=$(sqlite3 "$db" 'SELECT COUNT(*) FROM (
  SELECT p.fire_count, COUNT(a.alert_id) AS n, IFNULL(MAX(a.fire_no), 0) AS top
  FROM pair_state p
  JOIN rules r ON r.rule_id = p.rule_id AND r.deleted_at IS NULL
  LEFT JOIN alerts a ON a.rule_id = p.rule_id AND a.symbol = p.symbol
  GROUP BY p.rule_id, p.symbol
  HAVING n <> p.fire_count OR top <> p.fire_count);')
echo "rule/symbol pairs whose alerts do not match their firing count: $bad"
[ "$bad" = 0 ]
