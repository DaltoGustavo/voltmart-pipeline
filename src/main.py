from pyspark.sql import SparkSession
from bronze import run_bronze
from silver import run_silver
from gold import run_gold_faturamento_por_estado, run_gold_demanda_por_periodo
from helpers import configurar_ambiente_spark



def main():
    configurar_ambiente_spark()

    spark = SparkSession.builder.appName("voltmart-orders-pipeline").getOrCreate()

    run_bronze(spark, "data/raw/orders_data.parquet", "data/bronze/pedidos")

    run_silver(spark, "data/bronze/pedidos", "data/silver/pedidos")

    run_gold_faturamento_por_estado(spark, "data/silver/pedidos", "data/gold/faturamento_por_estado")

    run_gold_demanda_por_periodo(spark, "data/silver/pedidos", "data/gold/demanda_por_periodo")

    print("Pipeline executado com sucesso!")
    spark.stop()

if __name__=="__main__":
    main()

