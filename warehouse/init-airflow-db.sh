#!/bin/bash
# Create the Airflow metadata database if it does not already exist.
# This script runs before schema.sql (alphabetical ordering in
# /docker-entrypoint-initdb.d/) so that Airflow can connect on first boot.

set -e

psql -v ON_ERROR_STOP=1 --username "$POSTGRES_USER" --dbname "$POSTGRES_DB" <<-EOSQL
    SELECT 'CREATE DATABASE airflow'
    WHERE NOT EXISTS (SELECT FROM pg_database WHERE datname = 'airflow')\gexec
EOSQL

echo "Airflow database ensured."
