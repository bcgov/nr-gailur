# Data storage

The three lakehouses separate original evidence (Bronze), validated evidence (Silver) and report history, drafts and evaluation (Gold).

The `sqldb_gailur_operations.SQLDatabase` project tracks report requests, execution attempts and sanitized errors. The [Bronze inventory](../Notebooks/01_Evidence/README.md) stores document versions, attachment links and capture membership in managed Delta tables, not in the operations database.
