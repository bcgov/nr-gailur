# Data storage

The three lakehouses separate original evidence (Bronze), validated evidence (Silver) and report history, drafts and evaluation (Gold).

The empty `sqldb_gailur_operations.SQLDatabase` project is reserved for technical execution tracking, logs, application audit events and recovery. Business report runs stay in Gold. The database name is provisional. No operational tables, scripts, data or permissions are included.
