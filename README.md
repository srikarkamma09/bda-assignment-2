# Assignment 2 — Sales Analysis with Spark DataFrames

The CSV uses order IDs as transaction IDs and cities as store locations. Sales amount is quantity × unit price, and best-selling products are ranked by units sold. [Program output](output.txt)

## RDD and DataFrame comparison

| Aspect | RDD | DataFrame |
|---|---|---|
| Data representation | Partitioned Scala objects, here `(String, BigDecimal)` pairs | Rows with named, typed columns |
| Category revenue | `map` creates pairs and `reduceByKey` sums each category | `groupBy` and `sum` aggregate rows by category |
| Execution | Spark follows the RDD lineage and shuffles by key | Catalyst plans the column reads, aggregation, and shuffle |

Both approaches produced the same revenue totals for all seven categories.

## Lazy evaluation and query optimization

Defining the category revenue query submitted zero jobs. The `show` action submitted three jobs. Catalyst read only the needed CSV columns and used partial and final sums around the category shuffle.

The Spark UI DAG shows separate exchanges for order ID validation and category aggregation. The `AQEShuffleRead` nodes show Adaptive Query Execution combining small shuffle partitions. [Spark UI screenshot](screenshots/spark-sql-ui.png) · [Category revenue DAG](screenshots/category-revenue-dag.png)
