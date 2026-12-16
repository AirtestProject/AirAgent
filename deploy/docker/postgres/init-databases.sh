#!/bin/sh
# Create the backend and orchestration databases on first PostgreSQL initialization.
#
# Connect to the always-present "postgres" maintenance database so both
# application databases are created by this script, not just POSTGRES_DB by the
# image. Creating POSTGRES_DB again is a no-op, but keeps the flow explicit and
# self-contained.
#
# The orchestration database is separate: Django's database router deliberately
# does not migrate it, and the full orchestration role owns its schema.
#
# The postgres entrypoint sources non-executable .sh files. Keep this script safe
# in both modes: no `set -u` (it would leak into the entrypoint shell) and fail
# fast with an explicit message when a database name is missing.

if [ -z "${POSTGRES_USER:-}" ] || [ -z "${POSTGRES_DB:-}" ]; then
    echo "POSTGRES_USER and POSTGRES_DB are required" >&2
    exit 1
fi

create_database() {
    database="$1"
    if [ -z "$database" ]; then
        echo "database name is required" >&2
        exit 1
    fi

    echo "Ensuring database '${database}' exists"
    if ! psql -v ON_ERROR_STOP=1 \
              --username "$POSTGRES_USER" \
              --dbname postgres \
              -v database="$database" <<'SQL'
SELECT format('CREATE DATABASE %I', :'database')
WHERE NOT EXISTS (
    SELECT FROM pg_database WHERE datname = :'database'
)\gexec
SQL
    then
        echo "failed to create database '${database}'" >&2
        exit 1
    fi
}

create_database "$POSTGRES_DB"
create_database "$ORCHESTRATOR_DB_NAME"
