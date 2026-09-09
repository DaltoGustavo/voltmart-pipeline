from pyspark.sql import functions as F
from pyspark.sql import SparkSession
from helpers import configurar_ambiente_spark, ler_parquet, escrever_parquet
from validations import validar_schema, validar_chave_primaria

schema_esperado_bronze = {'order_date': 'timestamp_ntz', 
                            'order_id': 'bigint', 
                            'product': 'string', 
                            'product_id': 'double', 
                            'category': 'string', 
                            'purchase_address': 'string', 
                            'quantity_ordered': 'bigint', 
                            'price_each': 'double', 
                            'cost_price': 'double', 
                            'turnover': 'double', 
                            'margin': 'double', 
                            '_ingestion_timestamp': 'timestamp', 
                            '_source_file': 'string'}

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

    validar_schema(df, schema_esperado_bronze)
    validar_chave_primaria(df, ["order_id", "product_id"])

    escrever_parquet(df, output_path)
    return df

if __name__=="__main__":

    configurar_ambiente_spark()

    spark = SparkSession.builder.appName("teste-bronze").getOrCreate()

    df = run_bronze(spark, "data/raw/orders_data.parquet", "data/bronze/pedidos")
    df.show(5)
    df.printSchema()
    print(dict(df.dtypes))

  