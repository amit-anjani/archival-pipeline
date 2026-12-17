#!/bin/sh
# Runs once, when the Compose postgres service starts with an empty data volume
# (after 01-schema.sql). Seeds SEED_ROWS dummy rows (default 500,000).
set -e
echo "Seeding ${SEED_ROWS:-500000} rows into archival.archive_records..."
psql -v ON_ERROR_STOP=1 --username "$POSTGRES_USER" --dbname "$POSTGRES_DB" \
     -v rows="${SEED_ROWS:-500000}" -f /seed/seed.sql
