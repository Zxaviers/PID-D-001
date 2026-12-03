#!/bin/bash
# Mengisi master data MySQL bila berkasnya sudah ada (milik Azzam: src/sql/02_master_mysql.sql).
if [ -f /sql/02_master_mysql.sql ]; then
  echo "menerapkan /sql/02_master_mysql.sql"
  mysql -uroot -p"$MYSQL_ROOT_PASSWORD" < /sql/02_master_mysql.sql
else
  echo "master data belum ada di src/sql/02_master_mysql.sql, dilewati"
fi
