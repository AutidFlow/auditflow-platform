#!/bin/sh
# The SQL takes a lock and checks the existing data in one transaction.
set -eu
exec psql -X -q -f seed.sql
