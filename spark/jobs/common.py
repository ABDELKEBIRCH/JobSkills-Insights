"""Configuration commune : chemins du Data Lake, session Spark (S3A + Hudi), helpers Hudi."""
from __future__ import annotations

import os

from pyspark.sql import DataFrame, SparkSession

MINIO_ENDPOINT = os.getenv("MINIO_ENDPOINT", "http://minio:9000")
MINIO_ACCESS_KEY = os.getenv("MINIO_ACCESS_KEY", "minioadmin")
MINIO_SECRET_KEY = os.getenv("MINIO_SECRET_KEY", "minioadmin")
BUCKET = os.getenv("BUCKET", "datalake")
KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "kafka:9092")
KAFKA_TOPIC = os.getenv("KAFKA_TOPIC", "offres")
HUDI_TABLE_TYPE = os.getenv("HUDI_TABLE_TYPE", "COPY_ON_WRITE")  # ou MERGE_ON_READ


def s3(path: str) -> str:
    return f"s3a://{BUCKET}/{path}"


# Zones du Data Lake / Lakehouse
BRONZE_PATH = s3("bronze/offres")
CHECKPOINT_PATH = s3("checkpoints/bronze_offres")
SILVER_PATH = s3("silver/offres")
REJECTS_PATH = s3("silver/offres_rejets")
GOLD_PATHS = {
    "skills_monthly": s3("gold/skills_monthly"),
    "category_monthly": s3("gold/category_monthly"),
    "skill_ranking": s3("gold/skill_ranking"),
    "skill_cooccurrence": s3("gold/skill_cooccurrence"),
    "job_clusters": s3("gold/job_clusters"),
    "cluster_summary": s3("gold/cluster_summary"),
}
EXPORT_PATH = s3("gold_export")  # copies Parquet « à plat » lues par le tableau de bord
MODELS_PATH = s3("models")

HUDI_META_COLUMNS = ["_hoodie_commit_time", "_hoodie_commit_seqno", "_hoodie_record_key",
                     "_hoodie_partition_path", "_hoodie_file_name"]


def ensure_bucket(retries: int = 40, delay: float = 3.0) -> None:
    """Crée le bucket du Data Lake s'il n'existe pas (attend que MinIO soit prêt).

    L'image MinIO utilisée n'a plus de service d'initialisation (minio/mc n'est plus publiée) :
    le premier job Spark qui démarre crée donc le bucket.
    """
    import time

    from minio import Minio

    client = Minio(MINIO_ENDPOINT.replace("https://", "").replace("http://", ""),
                   access_key=MINIO_ACCESS_KEY, secret_key=MINIO_SECRET_KEY,
                   secure=MINIO_ENDPOINT.startswith("https://"))
    for attempt in range(1, retries + 1):
        try:
            if not client.bucket_exists(BUCKET):
                client.make_bucket(BUCKET)
                print(f"[lake] bucket « {BUCKET} » créé", flush=True)
            return
        except Exception as exc:  # noqa: BLE001 - MinIO pas encore prêt
            print(f"[lake] attente de MinIO ({attempt}/{retries}) : {exc}", flush=True)
            time.sleep(delay)
    raise RuntimeError(f"MinIO injoignable sur {MINIO_ENDPOINT}")


def get_spark(app_name: str, hudi: bool = True) -> SparkSession:
    ensure_bucket()
    builder = (
        SparkSession.builder.appName(app_name)
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.ui.enabled", os.getenv("SPARK_UI_ENABLED", "false"))
        # MinIO via S3A
        .config("spark.hadoop.fs.s3a.endpoint", MINIO_ENDPOINT)
        .config("spark.hadoop.fs.s3a.access.key", MINIO_ACCESS_KEY)
        .config("spark.hadoop.fs.s3a.secret.key", MINIO_SECRET_KEY)
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
    )
    if hudi:
        builder = (
            builder.config("spark.serializer", "org.apache.spark.serializer.KryoSerializer")
            .config("spark.kryo.registrator", "org.apache.spark.HoodieSparkKryoRegistrar")
            .config("spark.sql.extensions", "org.apache.spark.sql.hudi.HoodieSparkSessionExtension")
            .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.hudi.catalog.HoodieCatalog")
        )
    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark


def hudi_options(table: str, key: str, precombine: str, partition: str | None = None,
                 global_index: bool = False) -> dict[str, str]:
    """Options d'écriture Hudi.

    ``global_index`` : par défaut l'index de Hudi (BLOOM) ne cherche une clé QUE dans la partition de la
    ligne entrante. Si la même clé (job_id) arrive avec une autre partition (posted_month différent), elle
    est alors écrite une 2e fois => doublon. L'index GLOBAL_BLOOM cherche la clé dans toute la table et,
    avec ``update.partition.path``, DÉPLACE la ligne vers sa nouvelle partition au lieu de la dupliquer.
    """
    options = {
        "hoodie.table.name": table,
        "hoodie.datasource.write.recordkey.field": key,
        "hoodie.datasource.write.precombine.field": precombine,
        "hoodie.datasource.write.table.type": HUDI_TABLE_TYPE,
        "hoodie.datasource.write.operation": "upsert",
        # Une version plus ancienne (precombine plus petit) n'écrase jamais une version plus récente
        "hoodie.datasource.write.payload.class": "org.apache.hudi.common.model.DefaultHoodieRecordPayload",
        "hoodie.upsert.shuffle.parallelism": "2",
        "hoodie.insert.shuffle.parallelism": "2",
        "hoodie.bulkinsert.shuffle.parallelism": "2",
        "hoodie.datasource.hive_sync.enable": "false",
    }
    if global_index:
        options["hoodie.index.type"] = "GLOBAL_BLOOM"
        options["hoodie.bloom.index.update.partition.path"] = "true"
    if partition:
        options["hoodie.datasource.write.partitionpath.field"] = partition
        options["hoodie.datasource.write.hive_style_partitioning"] = "true"
    else:
        options["hoodie.datasource.write.partitionpath.field"] = ""
        options["hoodie.datasource.write.keygenerator.class"] = "org.apache.hudi.keygen.NonpartitionedKeyGenerator"
    return options


def write_hudi(df: DataFrame, path: str, table: str, key: str, precombine: str,
               partition: str | None = None, global_index: bool = False) -> None:
    (df.write.format("hudi").options(**hudi_options(table, key, precombine, partition, global_index))
     .mode("append").save(path))


def read_hudi(spark: SparkSession, path: str) -> DataFrame:
    df = spark.read.format("hudi").load(path)
    return df.drop(*[c for c in HUDI_META_COLUMNS if c in df.columns])


def export_parquet(df: DataFrame, name: str) -> None:
    """Copie Parquet « à plat » de la dernière version (lue par Streamlit, sans Spark)."""
    df.coalesce(1).write.mode("overwrite").parquet(f"{EXPORT_PATH}/{name}")