#!/bin/bash
# Menerapkan star schema warehouse bila berkasnya sudah ada (milik Azzam: src/sql/01_star_schema.sql).
# Berjalan hanya saat volume Postgres pertama kali dibuat. Setelah DDL berubah: docker compose down -v lalu up lagi.
set -e
if [ -f /sql/01_star_schema.sql ]; then
  echo "menerapkan /sql/01_star_schema.sql"
  psql -v ON_ERROR_STOP=1 --username "$POSTGRES_USER" --dbname "$POSTGRES_DB" -f /sql/01_star_schema.sql
else
  echo "star schema belum ada di src/sql/01_star_schema.sql, dilewati"
fi
