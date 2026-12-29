# PySpark Scale Lab

![ci](https://github.com/saleemdjima/pyspark-scale-lab/actions/workflows/ci.yaml/badge.svg)

A batch lakehouse on AWS built from a full year of Binance spot trades: 20 symbols, 2025,
525 GB of raw CSV. Spark on EMR Serverless writes Apache Iceberg tables registered in the
Glue catalog; Athena queries them. Every layout and maintenance choice below was measured
on this data, and the measurements are in this file.

## Architecture

```mermaid
flowchart LR
    subgraph SRC["Binance"]
        direction TB
        archives["Monthly trade archives<br/>20 symbols, 2025"]
        api["exchangeInfo API<br/>symbol rules"]
    end

    subgraph LAKE["Amazon S3 · KMS-encrypted"]
        direction TB
        raw[("raw/<br/>525 GB CSV, byte for byte")]
        subgraph ICE["Apache Iceberg tables · AWS Glue Data Catalog"]
            direction TB
            silver[("silver.trades<br/>2.17 B rows · days(event_ts)<br/>sorted by symbol, event_ts")]
            gold[("gold.bars_1m<br/>1-minute OHLCV, VWAP")]
            ref[("ref.symbols<br/>tick size, lot size")]
        end
    end

    subgraph EMR["Amazon EMR Serverless · Spark 4.0"]
        direction TB
        jsilver["silver.py<br/>insert-only MERGE"]
        jgold["gold.py<br/>rebuild whole days"]
        jref["ref.py<br/>replace snapshot"]
    end

    ec2["Amazon EC2<br/>download, checksum, unzip"]
    athena["Amazon Athena<br/>1 GiB scan cutoff per query"]

    archives --> ec2 --> raw
    api -- "fetch_exchange_info.sh" --> raw
    raw --> jsilver --> silver
    silver --> jgold --> gold
    raw --> jref --> ref
    silver -.-> athena
    gold -.-> athena
    ref -.-> athena

    classDef source fill:#f2f3f3,stroke:#545b64,color:#16191f
    classDef compute fill:#ed7100,stroke:#b35400,color:#ffffff
    classDef storage fill:#7aa116,stroke:#4d6b09,color:#ffffff
    classDef table fill:#ffffff,stroke:#7aa116,stroke-width:2px,color:#16191f
    classDef analytics fill:#8c4fff,stroke:#5a2fb3,color:#ffffff
    class archives,api source
    class ec2,jsilver,jgold,jref compute
    class raw storage
    class silver,gold,ref table
    class athena analytics
    style SRC fill:#fafafa,stroke:#aab7b8
    style LAKE fill:#f4f9ec,stroke:#7aa116
    style ICE fill:#ffffff,stroke:#7aa116,stroke-dasharray:4 3
    style EMR fill:#fff4eb,stroke:#ed7100
```

Solid arrows are Spark or ingestion writes; dotted arrows are Athena reads. Terraform in
`infra/` creates every AWS resource shown, plus IAM roles, KMS keys and budgets;
`scripts/bootstrap_state.sh` creates the Terraform state bucket.

Stack: EMR Serverless `emr-spark-8.0.0` (Spark 4.0.2, Iceberg 1.10.1, Python 3.13), Glue
Data Catalog, S3 with KMS encryption, Athena, Terraform. Region `eu-central-1`.

## Tables

`lab.silver.trades`: one row per trade.

| Column | Type | Note |
|---|---|---|
| `symbol` | string | |
| `trade_id` | bigint | unique per symbol |
| `event_ts` | timestamp | UTC, microseconds |
| `price`, `quantity` | decimal(20, 8) | no floating point |
| `is_buyer_maker` | boolean | |
| `is_best_match` | boolean | added by a schema migration, NULL before March 2025 |

- Written with an insert-only `MERGE INTO` on `(symbol, trade_id, event_ts)`: rerunning a
  month adds nothing.
- Partitioned by `days(event_ts)`, write distribution hash by partition, files sorted by
  `(symbol, event_ts)`.

`lab.gold.bars_1m`: one row per symbol and minute (open, high, low, close, volume,
trade_count, notional, vwap, buy_volume, sell_volume). A run recomputes whole days from
silver and replaces only those partitions (`overwritePartitions`), so it is idempotent.

`lab.ref.symbols`: one row per symbol, replaced as a whole from a raw `exchangeInfo`
snapshot kept under `raw/ref/`. Previous versions stay reachable as Iceberg snapshots.

## Measured results

Loaded so far: January to March 2025 in silver, January in gold.

| Run | Rows | Files | Duration | Cost |
|---|---|---|---|---|
| silver, January | 812,782,836 | 37 (3.14 GB) | 229 s | ≈ 0.30 $ |
| silver, February | +747,317,096 | 64 | 238 s | ≈ 0.30 $ |
| silver, March | +605,248,166 | 58 | 213 s | ≈ 0.27 $ |
| gold, January | 892,717 bars | 31 (41.9 MB) | 138 s | ≈ 0.10 $ |

Cross-check: BTCUSDT on 2025-01-08 has 5,171,208 trades in the raw CSV, in silver and in
gold.

### Sort order at write time

The same week (2025-01-06 to 2025-01-12, 145,082,574 rows) written twice, sorted by
`(symbol, event_ts)` and in arrival order. Bytes scanned by Athena:

| Query | Sorted by symbol | Arrival order |
|---|---|---|
| BTCUSDT, one day | 16.8 MB | 57.0 MB |
| BCHUSDT, one week | 59.1 MB | 295.4 MB |
| BTCUSDT, one week | 92.6 MB | 295.4 MB |
| all symbols, one hour | 76.5 MB | 68.6 MB |
| table size | 558.2 MB | 752.0 MB |

Sorting by symbol cuts single-symbol scans by 3 to 5 times and the table by 26 %; it costs
11 % on a time-range query. The silver table keeps the symbol sort.

### Partition evolution, days to hours

`REPLACE PARTITION FIELD` switched a copy of silver to `hours(event_ts)` from 2025-01-13 on,
without rewriting the earlier files. The same hour (2025-01-13, 14:00 to 15:00 UTC) scans
90.1 MB under the day spec and 11.5 MB under the hour spec (7.8 times less, the hour's share
of the day's trades). The price is 48 files of 5 MB on average for two days, against about
80 MB per daily file. A day of trades is smaller than one target file, so the day stays the
right partition grain for this volume.

### Small files and maintenance

One day landed as 24 hourly appends, then `rewrite_data_files` (sort strategy) and
`expire_snapshots`:

| | Before | After |
|---|---|---|
| files | 24 (6.1 MB average) | 1 |
| snapshots | 26 | 1 |
| BTCUSDT day, bytes scanned | 46.8 MB | 16.9 MB |
| BTCUSDT day, Athena engine time (median of 3) | 981 ms | 1,573 ms |

A second maintenance run rewrites and deletes nothing. The single file scans less but runs
slower: one 125 MB file gives Athena less parallelism than 24 small ones.

### Broadcast versus sort-merge join

Silver week joined with `ref.symbols` (20 rows), aggregated per asset, 4 fixed executors of
4 cores:

| Round | Sort-merge join | Broadcast hash join |
|---|---|---|
| 1 | 81.6 s | 99.0 s |
| 2 | 72.5 s | 106.3 s |

The broadcast join loses. The Spark event log shows why: each daily file holds one Parquet
row group, so the scan has 7 tasks for 16 cores, and with a broadcast the whole computation
runs in those 7 tasks. The sort-merge join shuffles 993.5 MB and uses more CPU in total, but
spreads the work over 29 tasks. Next experiment: more row groups per file.

The same join found that 84 % of BNBUSDT trades in January 2025 are off today's 0.1 tick
grid, and none are off the 0.01 grid: the tick size changed since. Joining history to
current reference data needs reference rows dated by validity (SCD type 2).

### Still open

BCHUSDT is 0.3 % of the week's rows but its one-week scan reads 59 MB. Page-level skipping
is confirmed (one row group per file, yet a BTCUSDT day reads a third of the column), so
this gap is not explained yet.

## Running it

Requirements: Linux or WSL, Python 3.13, [uv](https://docs.astral.sh/uv/), Java 17,
AWS CLI v2, Terraform 1.5 or newer.

```bash
uv sync
uv run pytest                                   # local Spark, Hadoop catalog, no AWS needed

terraform -chdir=infra init -backend-config=backend.hcl
terraform -chdir=infra apply

B=$(terraform -chdir=infra output -raw bucket_name)
scripts/submit_emr.sh silver --input "s3://$B/raw/monthly/*/*-2025-01.csv"
scripts/submit_emr.sh gold --start 2025-01-01 --end 2025-01-31
scripts/fetch_exchange_info.sh                  # prints the snapshot URI for ref
scripts/athena.sh "SELECT count(*) FROM silver.trades"
```

- `submit_emr.sh` packages `src/` under `code/<git sha>/`, so every run maps to a commit
  (`-dirty` if `src/` has uncommitted changes).
- It runs the module with `--catalog glue`, waits for the end, and prints the duration and
  the billed vCPU-hours and GB-hours.
- `SPARK_CONF` sizes the job, `NAME` labels the run.

## Repository layout

```text
src/pyspark_scale_lab/
  session.py               Spark session, Iceberg catalog (Glue on EMR, Hadoop locally)
  silver.py                raw CSV to lab.silver.trades, schema migration, MERGE
  gold.py                  silver to lab.gold.bars_1m
  ref.py                   exchangeInfo snapshot to lab.ref.symbols
  maintenance.py           compaction and snapshot expiry
  bench_sort.py, bench_join.py, partition_evolution.py, small_files.py
                           the experiments above
  job.py, features.py      shared transformations (bars, time columns)
scripts/                   EMR submit, Athena helper, ingestion and snapshot scripts
infra/                     Terraform: S3, KMS, Glue, Athena, EMR Serverless, IAM, budgets
tests/                     pytest on local Spark and a temporary Iceberg warehouse
config/symbols.txt         the 20 symbols, read by Terraform, scripts and Python
```

## Quality checks

CI runs on every pull request: `ruff check`, `ruff format --check`, `mypy` (strict),
`pytest`, `terraform fmt`, `terraform validate` and Checkov. Pre-commit hooks add Bandit,
gitleaks and private-key detection. IAM policies grant the
EMR role access to its own prefixes and Glue databases only.

## Cost

AWS usage from November to December 2026, all of it covered by credits, was about 8.20 $.
S3 storage of the raw CSV accounts for 91 % of it; an EMR job on one month of silver costs
about 0.30 $.
