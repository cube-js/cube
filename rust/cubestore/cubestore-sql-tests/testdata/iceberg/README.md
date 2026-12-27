Data and delete files of Iceberg tables, written by Iceberg 1.10.0 for Java:

- `types.*` and `evolved.*` by `INSERT` of Spark 3.5.6, with `write.format.default` set to the format.
  The table of `evolved.*` had the columns `id int, a int, f float, dec decimal(5, 2),
  st struct<x: int, y: int>, gone string` back then.
- `generic.*` by `GenericAppenderFactory`, 1000 rows. Every fifth has nothing but an id.
- `deleted_names.orc` and `deleted_ids.avro` by the same class. They delete the rows of `generic.*`
  whose `name` is null or `n7`, and those with an `id` from 100 to 119.
- `stripes.orc` by the same class, with the columns `1: id int, 2: name string`. It has 30 rows with
  an `id` from 0, in stripes of 10 rows.

`schemas.json` has the current schemas of the tables.
