# Decisions

| Date | Decision | Why |
|---|---|---|
| 2026-12 | PySpark `transform(df) -> df` functions for Silver and Gold | Testable, reusable code; `spark.sql()` where it reads better |
| 2026-12 | Deduplicate in Silver with Delta `MERGE` on the event ID; no streamdedup | The merge is durable across restarts and needs no extra state |
| 2026-12 | Bronze and Silver in Delta, Gold in Iceberg | Gold is the layer other engines read |
| 2026-12 | Bronze keeps 24 hours of raw events | About 165 events a second would fill the 10 GB quota within days; Gold holds the history |
| 2026-12 | ClickHouse serves Gold, with an API in front | A server built for many queries, with a managed cloud version |
| 2026-12 | No notebooks in production pipelines | Code must be reviewable and testable |
| 2026-12 | Cloud deployment after the pipeline works locally | Keeps trial credit for a working system |
| 2026-12 | Producer in Python |Keeps up at about 170 events a second using 39 MB |
| 2026-12 | At-least-once delivery from the source | Simple to reason about; Silver removes repeats |
| 2026-12 | One egress proxy per pipeline that needs the internet | The network identifies the caller, so there is no proxy password to leak |
