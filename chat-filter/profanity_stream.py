import os
import re
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, udf, to_json, struct, from_json, lit, when
from pyspark.sql.types import StringType, BooleanType, StructType, StructField

# Config via environment variables (container-friendly)
BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
INPUT_TOPIC = os.getenv("INPUT_TOPIC", "chat-messages")
OUTPUT_TOPIC = os.getenv("OUTPUT_TOPIC", "chat-messages-clean")
CHECKPOINT_DIR = os.getenv("CHECKPOINT_DIR", "/chkpt")

default_banned = ["hell", "damn", "idiot", "cunt"]

# Load banned words from a file (one per line) if provided; else from env comma list; else defaults
def load_banned_words():
    file_path = os.getenv("BANNED_WORDS_FILE") or "/app/banned_words.txt"
    words: list[str] = []
    try:
        if file_path and os.path.exists(file_path):
            with open(file_path, "r", encoding="utf-8") as f:
                for line in f:
                    w = line.strip()
                    if not w or w.startswith("#"):
                        continue
                    words.append(w)
    except Exception:
        # Fall back to env/defaults if file read fails
        words = []

    if not words:
        env_banned = os.getenv("BANNED_WORDS")
        if env_banned:
            words = [w.strip() for w in env_banned.split(",") if w.strip()]

    return words or default_banned

BANNED = load_banned_words()

def clean_and_flag(text: str):
    if text is None:
        return ("", False)
    txt, found = text, False
    for w in BANNED:
        p = re.compile(rf"\b{re.escape(w)}\b", re.IGNORECASE)
        if p.search(txt):
            found = True
            txt = p.sub("*" * len(w), txt)
    return (txt, found)

clean_udf = udf(lambda s: clean_and_flag(s)[0], StringType())
flag_udf = udf(lambda s: clean_and_flag(s)[1], BooleanType())

# Include Kafka connector; allow override via env
spark = (
    SparkSession.builder.appName("RealtimeChatProfanityFilter")
    .config(
        "spark.jars.packages",
        os.getenv(
            "SPARK_JARS_PACKAGES",
            "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1",
        ),
    )
    .config("spark.sql.shuffle.partitions", os.getenv("SPARK_SHUFFLE_PARTITIONS", "2"))
    .getOrCreate()
)
spark.sparkContext.setLogLevel("WARN")

# Log how many banned words were loaded (once on startup)
try:
    print(f"[profanity-filter] Loaded {len(BANNED)} banned words")
except Exception:
    pass

df = (
    spark.readStream.format("kafka")
    .option("kafka.bootstrap.servers", BOOTSTRAP)
    .option("subscribe", INPUT_TOPIC)
    .option("startingOffsets", os.getenv("STARTING_OFFSETS", "latest"))
    .option("failOnDataLoss", os.getenv("FAIL_ON_DATA_LOSS", "false"))
    .load()
)

# Support JSON input {"nick": "Alice", "text": "hello"};
# if not JSON, treat entire value as plain text and default nick to "anon".
raw = df.selectExpr("CAST(value AS STRING) as value")
in_schema = StructType([
    StructField("nick", StringType(), True),
    StructField("text", StringType(), True),
])
parsed = raw.select(from_json(col("value"), in_schema).alias("data"), col("value").alias("raw"))
msg_col = when(col("data").isNotNull() & col("data.text").isNotNull(), col("data.text")).otherwise(col("raw"))
nick_col = when(col("data").isNotNull() & col("data.nick").isNotNull(), col("data.nick")).otherwise(lit("anon"))

with_flags = parsed.select(
    nick_col.alias("nick"),
    msg_col.alias("original"),
    clean_udf(msg_col).alias("cleaned"),
    flag_udf(msg_col).alias("is_offensive"),
)

# Console sink for quick debugging
# Optional console sink for debugging; disabled by default.
if os.getenv("ENABLE_CONSOLE_SINK", "false").lower() in ("1", "true", "yes"): 
    with_flags.writeStream.outputMode("append").format("console").option("truncate", False) \
        .option("checkpointLocation", os.path.join(CHECKPOINT_DIR, "console")).start()

# Kafka sink with checkpointing; include nick in the output JSON
out_df = with_flags.select(to_json(struct("nick", "original", "cleaned", "is_offensive")).alias("value"))
out_df.writeStream.format("kafka").option("kafka.bootstrap.servers", BOOTSTRAP) \
    .option("topic", OUTPUT_TOPIC) \
    .option("checkpointLocation", CHECKPOINT_DIR) \
    .start()

spark.streams.awaitAnyTermination()
