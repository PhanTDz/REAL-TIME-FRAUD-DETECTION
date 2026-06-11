import os
import json
import time
from datetime import datetime

import numpy as np
import pandas as pd
import xgboost as xgb

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json, when, lit, from_unixtime
from pyspark.sql.types import StructType, StructField, StringType


APP_NAME = "fraud_streaming_pipeline"

KAFKA_TOPIC = "csv_stream"
KAFKA_BOOTSTRAP = "kafka1:29092,kafka2:29092,kafka3:29092"

PG_URL = "jdbc:postgresql://postgres:5432/fraud"
PG_TABLE = "public.fraud_predictions"
PG_USER = "postgres"
PG_PASS = "postgres"

CHECKPOINT = "/opt/spark/checkpoints/fraud_streaming_xgb"

MODEL_PATH = "/opt/spark/model/xgb_model.json"
FEATURE_COLS_PATH = "/opt/spark/model/feature_columns.json"

PG_COLS = [
    "id", "date", "client_id", "card_id", "amount", "use_chip",
    "merchant_id", "merchant_city", "merchant_state", "zip", "mcc", "errors",
    "model_score", "model_label", "batch_id", "created_at"
]


def build_spark() -> SparkSession:
    return SparkSession.builder.appName(APP_NAME).getOrCreate()


def _require_file(path: str) -> None:
    if not os.path.exists(path):
        raise FileNotFoundError(f"Missing artifact: {path}")


def load_artifacts():
    _require_file(MODEL_PATH)
    _require_file(FEATURE_COLS_PATH)

    booster = xgb.Booster()
    booster.load_model(MODEL_PATH)

    with open(FEATURE_COLS_PATH, "r", encoding="utf-8") as f:
        feature_cols = json.load(f)

    if not isinstance(feature_cols, list) or len(feature_cols) == 0:
        raise ValueError("feature_columns.json must be a non-empty list")

    return booster, feature_cols


def preprocess_like_train(pdf: pd.DataFrame, feature_cols: list) -> pd.DataFrame:
    X = pdf.reindex(columns=feature_cols)
    X = X.apply(pd.to_numeric, errors="coerce").fillna(0.0)
    X = X.copy()
    return X.astype("float32")


def predict_batch_factory(spark: SparkSession, model: xgb.Booster, feature_cols: list):
    def predict_batch(batch_df, batch_id: int):
        if batch_df.rdd.isEmpty():
            print(f"batch_id={batch_id} rows=0")
            return

        t0 = time.time()
        pdf_raw = batch_df.toPandas()

        X = preprocess_like_train(pdf_raw, feature_cols)
        dmat = xgb.DMatrix(X)
        proba = model.predict(dmat)
        pred = (proba >= 0.5).astype(np.int32)

        out_pdf = pdf_raw.copy()
        out_pdf["model_score"] = proba.astype("float64")
        out_pdf["model_label"] = pred.astype("int32")
        out_pdf["batch_id"] = int(batch_id)
        out_pdf["created_at"] = datetime.utcnow()

        if "event_time" in out_pdf.columns:
            out_pdf.drop(columns=["event_time"], inplace=True)

        out_pdf = out_pdf.reindex(columns=PG_COLS, fill_value=None)
        out_df = spark.createDataFrame(out_pdf)

        out_df = (
            out_df
            .withColumn("id", col("id").cast("bigint"))
            .withColumn("client_id", col("client_id").cast("bigint"))
            .withColumn("card_id", col("card_id").cast("bigint"))
            .withColumn("merchant_id", col("merchant_id").cast("bigint"))
            .withColumn("mcc", col("mcc").cast("bigint"))
            .withColumn("amount", col("amount").cast("double"))
            .withColumn("model_score", col("model_score").cast("double"))
            .withColumn("model_label", col("model_label").cast("int"))
            .withColumn("batch_id", col("batch_id").cast("bigint"))
            .withColumn("created_at", col("created_at").cast("timestamp"))
        )

        (
            out_df
            .select(*PG_COLS)
            .write
            .mode("append")
            .jdbc(
                url=PG_URL,
                table=PG_TABLE,
                properties={
                    "user": PG_USER,
                    "password": PG_PASS,
                    "driver": "org.postgresql.Driver"
                }
            )
        )

        print(f"batch_id={batch_id} rows={len(out_pdf)} time={time.time() - t0:.3f}s")

    return predict_batch


if __name__ == "__main__":
    spark = build_spark()
    spark.sparkContext.setLogLevel("WARN")

    raw_schema = StructType([
        StructField("id", StringType(), True),
        StructField("date", StringType(), True),
        StructField("client_id", StringType(), True),
        StructField("card_id", StringType(), True),
        StructField("amount", StringType(), True),
        StructField("use_chip", StringType(), True),
        StructField("merchant_id", StringType(), True),
        StructField("merchant_city", StringType(), True),
        StructField("merchant_state", StringType(), True),
        StructField("zip", StringType(), True),
        StructField("mcc", StringType(), True),
        StructField("errors", StringType(), True),
        StructField("event_time", StringType(), True)
    ])

    kafka_df = (
        spark.readStream
        .format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
        .option("subscribe", KAFKA_TOPIC)
        .option("startingOffsets", "latest")
        .option("failOnDataLoss", "false")
        .load()
    )

    parsed_df = (
        kafka_df
        .selectExpr("CAST(value AS STRING) AS json_str")
        .select(from_json(col("json_str"), raw_schema).alias("data"))
        .select("data.*")
    )

    clean_df = (
        parsed_df
        .filter(col("id").isNotNull())
        .filter(col("card_id").isNotNull())
        .filter(col("client_id").isNotNull())
        .filter(col("amount").isNotNull())
        .withColumn("merchant_city", when(col("merchant_city").isNull(), lit("")).otherwise(col("merchant_city")))
        .withColumn("merchant_state", when(col("merchant_state").isNull(), lit("")).otherwise(col("merchant_state")))
        .withColumn("zip", when(col("zip").isNull(), lit("")).otherwise(col("zip")))
        .withColumn("errors", when(col("errors").isNull(), lit("")).otherwise(col("errors")))
        .withColumn("event_time_ts", from_unixtime(col("event_time").cast("double")).cast("timestamp"))
    )

    model, feature_cols = load_artifacts()
    predict_batch = predict_batch_factory(spark, model, feature_cols)

    query = (
        clean_df
        .drop("event_time_ts")
        .writeStream
        .foreachBatch(predict_batch)
        .outputMode("append")
        .option("checkpointLocation", CHECKPOINT)
        .start()
    )

    query.awaitTermination()
