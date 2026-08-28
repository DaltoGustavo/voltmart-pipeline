from pyspark.sql import functions as F

def test_sem_produtos_tv(df_silver):
    """
    Garante que todos os produtos que tem TV no nome foram excluídos.
    """
    qtd = df_silver.filter(df_silver.product.contains("TV")).count()
    assert qtd == 0, f"Foram encontrados {qtd} produtos com TV na camada silver!"

def test_sem_pedidos_madrugada(df_silver):
    """
    Confere se a coluna time_of_day está sem valores nulos.
    """
    qtd = df_silver.filter(F.col("time_of_day").isNull()).count()
    assert qtd == 0, f"Foram encontrados {qtd} de pedidos sem horario definido!"

def test_purchase_state_valido(df_silver):
    """
    Confere se todos as siglas de estado possuem 2 caracteres apenas
    """
    qtd = df_silver.filter((F.length(F.col("purchase_state"))!= 2) | F.col("purchase_state").isNull()).count()
    assert qtd == 0, f"Foram encontrados {qtd} valores errados na coluna de estado."

def test_colunas_texto_minusculas(df_silver):
    """Garante que product e category estão padronizados em minúsculas."""

    qtd_product = df_silver.filter(F.col("product") != F.lower(F.col("product"))).count()
    qtd_category = df_silver.filter(F.col("category") != F.lower(F.col("category"))).count()
    assert qtd_product == 0, f"Encontrados {qtd_product} valores fora do padrão em product!"
    assert qtd_category == 0, f"Encontrados {qtd_category} valores fora do padrão em category!"