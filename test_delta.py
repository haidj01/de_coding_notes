from pyspark.sql import SparkSession

spark = (
    SparkSession.builder.appName("t")
    .config("spark.jars.packages", "io.delta:delta-spark_2.13:4.4.1")
    .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
    .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
    .getOrCreate()
)
print(spark.sparkContext._jsc.sc().listJars())
spark.range(3).write.format("delta").mode("overwrite").save("/tmp/delta_t")
print("OK")