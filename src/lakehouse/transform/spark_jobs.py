"""PySpark version of the transaction cleaning rules in `cleaning.clean_transactions`.

`tests/test_spark_and_postgres.py` checks that both produce the same output from the same raw data.
Used with `lakehouse run --engine spark` (Java 17+ and pyspark required). Runs in local mode, and the result is
collected to pandas because the Delta writer here is delta-rs.
"""

from __future__ import annotations

from pathlib import Path

import pandas as pd

from lakehouse.transform.cleaning import CHANNELS, TXN_STATUS, TXN_TYPES, CleanResult

OUT_COLS = ["transaction_id", "account_id", "txn_ts", "txn_date", "amount", "txn_type", "signed_amount", "currency",
            "channel", "merchant", "status", "updated_at"]
RAW_COLS = ["transaction_id", "account_id", "txn_ts", "amount", "txn_type", "channel", "merchant", "currency",
            "status", "updated_at"]
TS_FORMATS = ["yyyy-MM-dd'T'HH:mm:ssXXX", "yyyy-MM-dd'T'HH:mm:ssX", "yyyy-MM-dd'T'HH:mm:ss", "yyyy-MM-dd HH:mm:ss",
              "dd/MM/yyyy HH:mm", "dd/MM/yyyy", "yyyy-MM-dd"]

_session = None


def get_spark():
    global _session
    if _session is None:
        from pyspark.sql import SparkSession
        _session = (SparkSession.builder.master("local[2]").appName("lakehouse-transactions")
                    .config("spark.sql.session.timeZone", "UTC").config("spark.sql.ansi.enabled", "false")
                    .config("spark.ui.enabled", "false").config("spark.sql.shuffle.partitions", "4")
                    .config("spark.driver.host", "127.0.0.1").config("spark.driver.bindAddress", "127.0.0.1")
                    .getOrCreate())
        _session.sparkContext.setLogLevel("ERROR")
    return _session


def _enum(col, mapping: dict[str, str], default: str | None):
    from pyspark.sql import functions as F
    key = F.regexp_replace(F.lower(F.trim(col)), r"[\s\-]+", "_")
    expr = None
    for k, v in mapping.items():
        expr = F.when(key == k, F.lit(v)) if expr is None else expr.when(key == k, F.lit(v))
    return expr.otherwise(F.lit(default))


def _parse_ts(col):
    from pyspark.sql import functions as F
    c = F.when(F.trim(col) == "", F.lit(None)).otherwise(F.trim(col))
    return F.coalesce(*[F.to_timestamp(c, f) for f in TS_FORMATS])


def clean_transactions_spark(batches) -> CleanResult:
    from pyspark.sql import Window
    from pyspark.sql import functions as F
    from pyspark.sql.types import DecimalType, StringType, StructField, StructType

    spark = get_spark()
    schema = StructType([StructField(c, StringType(), True) for c in RAW_COLS])
    frames = []
    for b in batches:
        df = spark.read.schema(schema).json(str(Path(b.files[0])))
        frames.append(df.withColumn("_batch_id", F.lit(b.batch_id)))
    raw = frames[0]
    for f in frames[1:]:
        raw = raw.unionByName(f)
    # snapshot the record exactly as received BEFORE any column is overwritten (used for quarantine)
    raw = (raw.withColumn("_raw_json", F.to_json(F.struct(*[F.col(c) for c in RAW_COLS]),
                                                  {"ignoreNullFields": "false"}))
           .withColumn("_rid", F.monotonically_increasing_id()))

    def blank_null(c):
        return F.when(F.trim(c) == "", F.lit(None)).otherwise(F.trim(c))

    tid = F.upper(blank_null(F.col("transaction_id")))
    acct = F.upper(blank_null(F.col("account_id")))
    num = F.regexp_replace(F.regexp_replace(F.upper(F.trim(F.col("amount"))), "ZAR|R|,", ""), r"[\s ]", "")
    amt = F.when(num.rlike(r"^-?\d+(\.\d+)?$"), num.cast(DecimalType(18, 2)))
    amt = F.when(F.abs(amt) < F.lit(10 ** 15), amt)  # same magnitude guard as the pandas parser
    ttype = _enum(F.col("txn_type"), TXN_TYPES, None)

    w = (raw.withColumn("transaction_id", tid).withColumn("account_id", acct)
         .withColumn("txn_ts", _parse_ts(F.col("txn_ts"))).withColumn("updated_at", _parse_ts(F.col("updated_at")))
         .withColumn("_amt", amt)
         .withColumn("txn_type", F.coalesce(ttype, F.when(F.col("_amt") < 0, F.lit("DEBIT"))))
         .withColumn("amount", F.abs(F.col("_amt"))))
    reason = (F.when(~F.coalesce(F.col("transaction_id").rlike(r"^T\d{8}$"), F.lit(False)), "invalid_transaction_id")
              .when(F.col("account_id").isNull(), "missing_account_id")
              .when(F.col("updated_at").isNull(), "invalid_updated_at")
              .when(F.col("txn_ts").isNull(), "invalid_txn_ts")
              .when(F.col("amount").isNull(), "invalid_amount")
              .when(F.col("amount") == 0, "non_positive_amount")
              .when(F.col("txn_type").isNull(), "invalid_txn_type"))
    w = w.withColumn("_reason", reason).cache()

    rows_in = w.count()
    rejected_sdf = w.filter(F.col("_reason").isNotNull())
    rej_pd = rejected_sdf.select(F.col("_reason").alias("reason"), F.col("_raw_json").alias("record_json"),
                                 "_batch_id").toPandas()

    ok = w.filter(F.col("_reason").isNull())
    ok_count = ok.count()
    ranked = ok.withColumn("_rn", F.row_number().over(
        Window.partitionBy("transaction_id").orderBy(F.col("updated_at").desc(), F.col("_rid").desc()))
    ).filter(F.col("_rn") == 1)
    final = (ranked.withColumn("txn_date", F.to_date("txn_ts"))
             .withColumn("signed_amount", F.when(F.col("txn_type") == "DEBIT", -F.col("amount")).otherwise(F.col("amount")))
             .withColumn("currency", F.coalesce(F.upper(blank_null(F.col("currency"))), F.lit("ZAR")))
             .withColumn("channel", _enum(F.col("channel"), CHANNELS, "UNKNOWN"))
             .withColumn("merchant", F.coalesce(blank_null(F.col("merchant")), F.lit("UNKNOWN")))
             .withColumn("status", _enum(F.col("status"), TXN_STATUS, "UNKNOWN"))
             .select(*OUT_COLS, "_batch_id", "_raw_json"))
    clean = final.toPandas()
    w.unpersist()
    for c in ("txn_ts", "updated_at"):
        clean[c] = pd.to_datetime(clean[c], utc=True).astype("datetime64[us, UTC]")
    clean = clean.sort_values("transaction_id").reset_index(drop=True)
    from collections import Counter
    stats = {"rows_in": rows_in, "rows_clean": len(clean), "rows_rejected": len(rej_pd),
             "duplicates_removed": ok_count - len(clean), "rejected_by_reason": dict(Counter(rej_pd["reason"]))}
    return CleanResult(clean, rej_pd, stats)
