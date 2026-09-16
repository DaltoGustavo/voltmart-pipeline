import os
import sys


def configurar_ambiente_spark():
    """
    Função para configurar o ambiente virtual necessário (Hadoop/winutils + Python) para o spark funcionar corretamente no windows.
    """
    os.environ["HADOOP_HOME"] = "C:\\hadoop"
    os.environ["PATH"] += os.pathsep + "C:\\hadoop\\bin"
    os.environ["PYSPARK_PYTHON"] = sys.executable
    os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable


def ler_parquet(spark, path):
    """
    Função que faz a leitura do arquivo parquet de um caminho especificado.
    """
    df = spark.read.parquet(path)

    return df


def escrever_parquet(df, path, mode="overwrite"):
    """
    Função que escreve um DataFrame em parquet no caminho especificado.
    """
    df.write.mode(mode).parquet(path)
