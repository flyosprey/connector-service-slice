#!/bin/sh
set -e

mkdir -p /app/data
chown -R appuser:appgroup /app/data

exec gosu appuser "$@"