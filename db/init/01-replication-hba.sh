#!/bin/bash
# Runs during the primary's first initialization. The default pg_hba.conf
# permits replication only from localhost; the standby connects from another
# container, so allow it as a password-authenticated replication client.
set -euo pipefail

echo "host replication ${REPLICATION_USER:-scenario} 0.0.0.0/0 scram-sha-256" >> "$PGDATA/pg_hba.conf"
