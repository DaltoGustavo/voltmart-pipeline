from pyspark.sql import functions as F

def run_silver(spark, bronze_path, output_path):
    """
    Limpeza e padronização dos dados do dataframe de pedidos, conforme requisitos definidos pelo time de machine learning.
    """
    df = spark.read.parquet(bronze_path)

    # Removendo os pedidos feitos entre 0h e 5h.
    df = df.filter(~((F.hour(F.col("order_date")) >= 0 ) & (F.hour(F.col("order_date")) <= 5)))

    # Criando a coluna time_of_day
    df = df.withColumn("time_of_day", 
                       F.when((F.hour(F.col("order_date"))>=5) & (F.hour(F.col("order_date")) < 12 ), "morning")
                       .when((F.hour(F.col("order_date")) >= 120) & (F.hour(F.col("order_date")) < 18), "afternoon")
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

    

    df.write.mode("overwrite").parquet(output_path)
    return df


if __name__=="__main__":
    import os
    from pyspark.sql import SparkSession

    os.environ["HADOOP_HOME"] = "C:\\hadoop"
    os.environ["PATH"] += os.pathsep + "C:\\hadoop\\bin"

    spark = SparkSession.builder.appName("teste-silver").getOrCreate()

    df = run_silver(spark, "data/bronze/pedidos", "data/silver/pedidos")
    df.show(5)
    df.printSchema()