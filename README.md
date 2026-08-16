# Sales Data ETL Pipeline (PySpark)

A small, realistic PySpark ETL job: reads raw sales data, cleans it, joins it with
a region lookup table using a **broadcast join**, computes a running revenue total
with a **window function**, and writes the result as **partitioned Parquet** —
mirroring how data is commonly laid out in an S3 data lake (`s3://bucket/region=North/...`).

## What it does

- **Extract** — reads raw sales CSV and a region lookup CSV
- **Transform**
  - Cleans nulls and duplicate `order_id`s
  - Broadcast-joins the (small) region lookup table against the (larger) sales
    data, avoiding a costly shuffle on the big dataset
  - Computes a running revenue total per region, ordered by date, using a
    Spark window function
- **Load** — writes the result as Parquet, partitioned by `region`

## Tech stack

PySpark · Python 3.x

## Project structure

```
pyspark-sales-etl/
├── README.md
├── requirements.txt
├── .gitignore
├── data/
│   ├── sample_sales.csv
│   └── region_lookup.csv
└── src/
    └── etl_pipeline.py
```

## How to run

```bash
pip install -r requirements.txt

python src/etl_pipeline.py \
    --input data/sample_sales.csv \
    --lookup data/region_lookup.csv \
    --output output/
```

Output lands in `output/region=North/`, `output/region=South/`, etc.

## Why these choices

- **Broadcast join**: the region lookup table is tiny (a handful of rows), so
  broadcasting it to every executor is far cheaper than shuffling the full
  sales dataset to join on region.
- **Window function**: running totals need to see all prior rows within a
  region, ordered by date — a window function does this without a self-join.
- **`repartition("region")` before `partitionBy("region")` on write**: aligns
  Spark's physical partitions with the output partition column so each
  partition is written by a single task instead of many small files.

## What I'd add next

- Read/write directly from S3 via the `s3a` connector instead of local files
- Simulate and handle a skewed partition (e.g. one region with 90% of the data)
- Package this as a scheduled AWS Glue job
