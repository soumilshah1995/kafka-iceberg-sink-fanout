"""
1) Pause the sink (no new writes while redefining the table in Spark):

   curl -sS -X PUT http://localhost:8084/connectors/iceberg-sink/pause

2) In Jupyter, run the Spark code below (same session options as your read script).
   WAREHOUSE must match Connect: file:/var/iceberg-warehouse  -> Spark file:///var/iceberg-warehouse
   (symlink: .../iceberg-warehouse -> /var/iceberg-warehouse on the Mac if needed)

3) register-iceberg-sink.json uses iceberg.tables.auto-create-enabled=false. Re-apply the connector:

   ./scripts/register-sink.sh

4) Resume the sink:

   curl -sS -X PUT http://localhost:8084/connectors/iceberg-sink/resume

  spark-submit --packages org.apache.iceberg:iceberg-spark-runtime-4.0_2.13:1.10.0,org.apache.hadoop:hadoop-aws:3.3.4 \
    --conf spark.sql.extensions=org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions \
    --conf spark.sql.catalog.dev=org.apache.iceberg.spark.SparkCatalog \
    --conf spark.sql.catalog.dev.type=hadoop \
    --conf spark.sql.catalog.dev.warehouse=file:///var/iceberg-warehouse \
    --conf spark.sql.defaultCatalog=dev \
    --master 'local[*]' \
    ./spark_define_orders_variant.py

"""
import os
import sys
from pyspark.sql import SparkSession

WAREHOUSE = "file:///var/iceberg-warehouse"

try:
    s = SparkSession.getActiveSession()
    if s is not None:
        s.stop()
except Exception:
    pass

os.environ["PYSPARK_PYTHON"] = sys.executable
os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable

if not os.path.exists("/var/iceberg-warehouse"):
    raise SystemExit(
        "Create symlink first, e.g.\n"
        "  sudo ln -sf <project>/iceberg-warehouse /var/iceberg-warehouse"
    )

spark = (
    SparkSession.builder
    .appName("DefineOrdersWithVariant")
    .config("spark.jars.packages","org.apache.iceberg:iceberg-spark-runtime-4.0_2.13:1.10.0,org.apache.hadoop:hadoop-aws:3.3.4")
    .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
    .config("spark.sql.catalog.dev", "org.apache.iceberg.spark.SparkCatalog")
    .config("spark.sql.catalog.dev.type", "hadoop")
    .config("spark.sql.catalog.dev.warehouse", WAREHOUSE)
    .config("spark.sql.defaultCatalog", "dev")
    .master("local[*]")
    .getOrCreate()
)

spark.sql("DROP TABLE IF EXISTS dev.default.orders")

spark.sql(
    """
    CREATE TABLE dev.default.orders (
        order_id       STRING,
        site_id        STRING,
        product_name   STRING,
        order_value    STRING,
        priority       STRING,
        order_date     STRING,
        ts             STRING,
        event_variant  VARIANT
    )
    USING iceberg
    TBLPROPERTIES (
        'format-version' = '3'
    )
    """
)

print("Table defined:")
spark.sql("DESCRIBE TABLE dev.default.orders").show(truncate=False, vertical=True)

# spark.stop()
