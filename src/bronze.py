from pyspark.sql import functions as F
from pyspark.sql import SparkSession
from helpers import configurar_ambiente_spark, ler_parquet, escrever_parquet

def run_bronze(spark, input_path, output_path):
    """
    ingestão dos dados brutos sem nenhuma transformação.
    """
    df = ler_parquet(spark, input_path)
    df = (
        df
        .withColumn("_ingestion_timestamp", F.current_timestamp())
        .withColumn("_source_file", F.lit(input_path))
    )

    escrever_parquet(df, output_path)
    return df

if __name__=="__main__":

    configurar_ambiente_spark()

    spark = SparkSession.builder.appName("teste-bronze").getOrCreate()

    df = run_bronze(spark, "data/raw/orders_data.parquet", "data/bronze/pedidos")
    df.show(5)
    df.printSchema()