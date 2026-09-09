from pyspark.sql import functions as F
from helpers import ler_parquet, escrever_parquet, configurar_ambiente_spark
from pyspark.sql import SparkSession
from validations import validar_schema, validar_chave_primaria

schema_esperado_silver = {'order_date': 'date', 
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
                          '_source_file': 'string', 
                          'time_of_day': 'string', 
                          'purchase_state': 'string'}

def run_silver(spark, bronze_path, output_path):
    """
    Limpeza e padronização dos dados do dataframe de pedidos, conforme requisitos definidos pelo time de machine learning.
    """
    df = ler_parquet(spark, bronze_path)

    # Removendo os pedidos feitos entre 0h e 5h.
    df = df.filter(~((F.hour(F.col("order_date")) >= 0 ) & (F.hour(F.col("order_date")) <= 5)))

    # Criando a coluna time_of_day
    df = df.withColumn("time_of_day", 
                       F.when((F.hour(F.col("order_date"))>=5) & (F.hour(F.col("order_date")) < 12 ), "morning")
                       .when((F.hour(F.col("order_date")) >= 12) & (F.hour(F.col("order_date")) < 18), "afternoon")
                       .otherwise("evening")
                       )
    # Convertendo a coluna order_date para date.
    df = df.withColumn("order_date", F.to_date(F.col("order_date")))

    # Removendo todos os produtos que possuem "TV"
    df = (
        df.filter(~(F.col("product").contains("TV")))
          .withColumn("product", F.lower(F.col("product")))
          .withColumn("category", F.lower(F.col("category")))
          )

    # Extraindo o estado da coluna de endereço.
    df =(df.withColumn("splits", F.split(F.col("purchase_address"), ",").getItem(2))
        .withColumn("purchase_state", F.split(F.col("splits"), " ").getItem(1))).drop("splits")

    validar_schema(df, schema_esperado_silver)
    validar_chave_primaria(df, ["order_id","product_id"])

    escrever_parquet(df, output_path)
    return df


if __name__=="__main__":
    
    configurar_ambiente_spark()

    spark = SparkSession.builder.appName("teste-silver").getOrCreate()

    df = run_silver(spark, "data/bronze/pedidos", "data/silver/pedidos")
    df.show(5)
    df.printSchema()
    print(dict(df.dtypes))
    df.groupBy("time_of_day").count().show()