from pyspark.sql import functions as F

def run_bronze(spark, input_path, output_path):
    """
    ingestão dos dados brutos sem nenhuma transformação.
    """
    df = spark.read.parquet(input_path)
    df = (
        df
        .withColumn("_ingestion_timestamp", F.current_timestamp())
        .withColumn("_source_file", F.lit(input_path))
    )

    df.write.mode("overwrite").parquet(output_path)
    return df

if __name__=="__main__":
    import os
    from pyspark.sql import SparkSession

    os.environ["HADOOP_HOME"] = "C:\\hadoop"
    os.environ["PATH"] += os.pathsep + "C:\\hadoop\\bin"

    spark = SparkSession.builder.appName("teste-bronze").getOrCreate()

    df = run_bronze(spark, "data/raw/orders_data.parquet", "data/bronze/pedidos")
    df.show(5)
    df.printSchema()