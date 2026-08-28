from pyspark.sql import functions as F
from pyspark.sql.types import DecimalType 

def run_gold_faturamento_por_estado(spark, silver_path, output_path):
    """
    Adicionando faturamento total, quantidade de pedidos e ticket médio por estado.
    """
    df = spark.read.parquet(silver_path)

    df_gold = (
        df.groupBy("purchase_state").agg(
            F.sum(F.col("quantity_ordered") * F.col("price_each")).cast(DecimalType(12,2)).alias("faturamento_total"),
            F.count("order_id").alias("qtd_pedidos"),
            F.avg(F.col("quantity_ordered") * F.col("price_each")).cast(DecimalType(12,2)).alias("ticket_medio")
        )
    )

    df_gold.write.mode("overwrite").parquet(output_path)
    return df_gold

def run_gold_demanda_por_periodo(spark, silver_path, output_path):
    """
    Adiciona quantidade de pedidos por periodo do dia e categoria.
    """

    df = spark.read.parquet(silver_path)

    df_gold = (
        df.groupBy("time_of_day", "category")
        .agg(
            F.count("order_id").alias("qtd_pedidos"),
            F.sum(F.col("quantity_ordered")).alias("unidades_vendidas"))
    ).orderBy("time_of_day", F.desc("qtd_pedidos"))

    df_gold.write.mode("overwrite").parquet(output_path)
    return df_gold

if __name__ == "__main__":
    import os
    os.environ["HADOOP_HOME"] = "C:\\hadoop"
    os.environ["PATH"] += os.pathsep + "C:\\hadoop\\bin"
    
    from pyspark.sql import SparkSession
    spark = SparkSession.builder.appName("teste-gold").getOrCreate()
    
    df1 = run_gold_faturamento_por_estado(spark, "data/silver/pedidos", "data/gold/faturamento_por_estado")
    df1.show(10)
    
    df2 = run_gold_demanda_por_periodo(spark, "data/silver/pedidos", "data/gold/demanda_por_periodo")
    df2.show(10)