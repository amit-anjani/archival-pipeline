#!/bin/sh
# Creates the schema (if needed) and adds dummy rows to the postgres-db container.
# Usage: db/seed.sh [rows] [container]
set -e
ROWS=${1:-500000}
CONTAINER=${2:-postgres-db}
DIR=$(cd "$(dirname "$0")" && pwd)
PSQL="docker exec -i $CONTAINER psql -v ON_ERROR_STOP=1 -U admin -d mydb"
$PSQL < "$DIR/schema.sql"
$PSQL -v rows="$ROWS" < "$DIR/seed.sql"
$PSQL -c "SELECT entity_type, count(*) FROM archival.archive_records GROUP BY 1 ORDER BY 1;" \
      -c "SELECT count(*) AS total, max(id) AS max_id FROM archival.archive_records;"
