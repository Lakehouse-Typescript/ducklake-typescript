# DuckLake features

[Project overview](README.md) · [Quick start](README.md#quick-start) · [Guide](GUIDE.md)

## Bring Parquet files into a lake

- Open a [SQLite or PostgreSQL catalog](GUIDE.md#catalogs-and-files) and store data locally or in [object storage](GUIDE.md#object-storage).
- [Register existing Parquet files](GUIDE.md#register-parquet-files) in place. For new writes, choose partitions by column value or [calendar period](GUIDE.md#calendar-partitions).

## Commit changes together

- Group writes across tables in a [transaction](GUIDE.md#transactions). Record the author and message, and use `expectedSnapshot` to check the starting version.
- Compare the original and current rows in the [orders example](examples/orders.ts) using the snapshot ID returned by the first commit.

## Read a snapshot

- [Pin a table](GUIDE.md#pinned-scans) to reuse its schema and snapshot across several queries.
- Use `read` to collect rows or [stream a scan](GUIDE.md#streaming-scans) with a column selection, filter and row limit.
- Read exact decimal amounts as strings and 64-bit integers as `bigint` with the [TypeScript value mappings](GUIDE.md#values-and-compatibility).
