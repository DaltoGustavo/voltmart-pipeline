from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from helpers import configurar_ambiente_spark, ler_parquet


def validar_schema(df, colunas_esperadas):
    """
    Valida se o schema do DataFrame corresponde ao schema esperado.
    colunas_esperadas: dict no formato {"nome_coluna": "tipo_dado"}
    Lança ValueError se houver divergência.
    """

    schema_atual = dict(df.dtypes)

    for nome_coluna, tipo_dado in colunas_esperadas.items():
        if nome_coluna in schema_atual:
            if tipo_dado == schema_atual[nome_coluna]:
                pass
            else:
                raise ValueError(
                    f"Tipo incorreto na coluna '{nome_coluna}': esperado '{tipo_dado}', encontrado '{schema_atual[nome_coluna]}'."
                )
        else:
            raise ValueError(f"Coluna '{nome_coluna}' não encontrada no DataFrame.")

    print("Schema verificado! Todas as informações batendo.")


def validar_chave_primaria(df, colunas_chave):
    """
    Valida se as colunas informadas funcionam como chave primária:
    sem nulos e sem duplicatas na combinação de valores.
    Lança ValueError se houver violação.

    Obs: colunas_chave:list
    """
    coluna_nula = None
    for colunas in colunas_chave:
        if coluna_nula is None:
            coluna_nula = F.col(colunas).isNull()
        else:
            coluna_nula = coluna_nula | F.col(colunas).isNull()

    df_nulos = df.filter(coluna_nula)
    qtd_nulos = df_nulos.count()

    if qtd_nulos > 0:
        raise ValueError(
            f"Foram econtrados {qtd_nulos} linhas com valores nulos na chave primaria."
        )

    contagem = df.groupBy(colunas_chave).count()
    contagem = contagem.filter(F.col("count") > 1).count()

    if contagem > 0:
        raise ValueError(f"Foram encontradas {contagem} linhas duplicadas!")

    print("Chave primária validada com sucesso: sem nulos e sem duplicatas.")


if __name__ == "__main__":

    configurar_ambiente_spark()

    spark = SparkSession.builder.appName("teste-validação").getOrCreate()
    df = ler_parquet(spark, "data/bronze/pedidos")

    validar_chave_primaria(df, ["order_id", "product_id", "category"])
    print("validação rodou com sucesso! 0 erros encontrados.")
