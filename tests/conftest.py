import os 

os.environ["HADOOP_HOME"] = "C:\\hadoop"
os.environ["PATH"] += os.pathsep + "C:\\hadoop\\bin"

import pytest
from pyspark.sql import SparkSession

@pytest.fixture(scope="session")
def spark():
    """
    Cria uma SparkSession única, compartilhada por todos os testes da sessão de execução.
    """

    spark = SparkSession.builder.appName("testes-voltmart").getOrCreate()
    yield spark
    spark.stop()

@pytest.fixture(scope="session")
def df_silver(spark):
    """
    Carrega o resultado da camada Silver, para ser reutilizado em varios testes.
    """
    return spark.read.parquet("data/silver/pedidos")