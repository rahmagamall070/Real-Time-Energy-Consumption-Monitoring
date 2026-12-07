
import datetime
import json
import math
import os
import sys
import warnings
from kafka import KafkaConsumer
import pandas as pd
import psycopg2

warnings.filterwarnings("ignore")
os.environ["PYSPARK_PYTHON"] = sys.executable
os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable

from pyspark.sql import SparkSession
from pyspark.sql.functions import avg, count, sum as _sum
from pyspark.sql.types import DoubleType, StringType, StructField, StructType

# ==============================================================================
# 1. إعداد جلسة Spark محلياً بأقصى استقرار على ويندوز
# ==============================================================================
spark = (
    SparkSession.builder.appName("RealTime_Energy_Monitoring_PostgreSQL")
    .master("local[1]")
    .config("spark.driver.host", "127.0.0.1")
    .config("spark.driver.bindAddress", "127.0.0.1")
    .config("spark.python.worker.reuse", "true")
    .config("spark.python.worker.timeout", "600")
    .config("spark.network.timeout", "600s")
    .config("spark.sql.execution.arrow.pyspark.enabled", "false")
    .config("spark.sql.shuffle.partitions", "1")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("ERROR")

# ==============================================================================
# 2. إعداد الاتصال بـ PostgreSQL
# ==============================================================================
DB_CONFIG = {
    "host": "localhost",
    "database": "energy_db",
    "user": "postgres",
    "password": "admin123",
}

# ==============================================================================
# 3. الاتصال بقناة البيانات النظيفة في Kafka
# ==============================================================================
consumer = KafkaConsumer(
    "clean-energy-topic",
    bootstrap_servers="localhost:9092",
    auto_offset_reset="earliest",
    enable_auto_commit=True,
    group_id="spark-postgresql-group-v3",
    value_deserializer=lambda x: json.loads(x.decode("utf-8")),
)

energy_schema = StructType([
    StructField("source", StringType(), True),
    StructField("timestamp", StringType(), True),
    StructField("device_id", StringType(), True),
    StructField("energy_usage", DoubleType(), True),
    StructField("voltage", DoubleType(), True),
    StructField("renewable_output", DoubleType(), True),
])


def to_float(val):
    try:
        return (
            float(val) if val is not None and str(val).strip() != "" else None
        )
    except ValueError:
        return None


def clean_num(val):
    if val is None:
        return 0.0
    f = float(val)
    return 0.0 if math.isnan(f) or math.isinf(f) else round(f, 4)


def save_to_postgresql(rows_list, new_spikes):
    conn = psycopg2.connect(**DB_CONFIG)
    cursor = conn.cursor()

    now = datetime.datetime.now()

    insert_cons = """
        INSERT INTO device_consumption (window_time, device_name, total_kwh)
        VALUES (%s, %s, %s)
    """
    for row in rows_list:
        device_label = f"{row['device_id']} ({row['source']})"
        cursor.execute(
            insert_cons,
            (now, device_label, clean_num(row["total_energy_kwh"])),
        )

    insert_alert = """
        INSERT INTO power_alerts (alert_time, device_name, power_kw, message)
        VALUES (%s, %s, %s, %s)
    """
    for spike in new_spikes:
        cursor.execute(
            insert_alert,
            (
                now,
                spike["device_id"],
                spike["energy_usage"],
                f"⚠️ Sudden power surge detected! Voltage: {spike['voltage']}V",
            ),
        )

    conn.commit()
    cursor.close()
    conn.close()


print(
    "🚀 Spark Consumer is listening to 'clean-energy-topic' and saving to PostgreSQL..."
)

all_records = []
batch_id = 0

try:
    while True:
        msg_pack = consumer.poll(timeout_ms=4000, max_records=100)
        new_spikes = []

        for topic_partition, messages in msg_pack.items():
            for msg in messages:
                data = msg.value
                usage = to_float(data.get("energy_usage"))
                volt = to_float(data.get("voltage"))
                dev_id = data.get("device_id")

                record = {
                    "source": data.get("source"),
                    "timestamp": data.get("timestamp"),
                    "device_id": dev_id,
                    "energy_usage": usage,
                    "voltage": volt,
                    "renewable_output": to_float(data.get("renewable_output")),
                }
                all_records.append(record)

                if usage is not None and usage > 4.0:
                    new_spikes.append({
                        "device_id": dev_id,
                        "energy_usage": usage,
                        "voltage": volt,
                    })

        if msg_pack and all_records:
            # الاحتفاظ بآخر 2000 قراءة فقط لتخفيف الحمل على المعالج والرام
            if len(all_records) > 2000:
                all_records = all_records[-2000:]

            df = spark.createDataFrame(all_records, schema=energy_schema)

            aggregated_df = (
                df.groupBy("source", "device_id")
                .agg(
                    count("*").alias("readings_count"),
                    _sum("energy_usage").alias("total_energy_kwh"),
                    avg("voltage").alias("avg_voltage"),
                    _sum("renewable_output").alias("total_renewable_kw"),
                )
                .orderBy("source", "device_id")
            )

            print(
                f"\n==================== Micro-Batch {batch_id} (Active Records: {len(all_records)}) ===================="
            )
            aggregated_df.show(truncate=False)

            # استخدام collect() الخفيفة بدل toPandas() لمنع Timeout
            rows_list = [row.asDict() for row in aggregated_df.collect()]
            save_to_postgresql(rows_list, new_spikes)
            print(
                f"[Saved to PostgreSQL] -> energy_db (Spikes detected: {len(new_spikes)})"
            )

            batch_id += 1

except KeyboardInterrupt:
    print("\nStopped Spark Consumer.")
finally:
    consumer.close()
    spark.stop()
