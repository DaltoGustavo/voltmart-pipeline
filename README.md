# Voltmart Orders Pipeline

Pipeline de dados para limpeza e agregação de pedidos de e-commerce da Voltmart,
construído para alimentar um modelo de forecasting de demanda do time de Machine Learning.

## Contexto

Como Data Engineer, recebi um arquivo bruto (`orders_data.parquet`) com pedidos do
último ano, contendo inconsistências típicas de dados de produção (horários fora do
esperado, produtos descontinuados, texto não padronizado). O objetivo foi limpar,
padronizar e agregar esses dados seguindo os requisitos definidos pelo time de ML (pipeline adaptado de um exercicio de limpeza de dados).

## Arquitetura

O projeto segue a arquitetura medalhão (Bronze → Silver → Gold), usando PySpark
e Parquet.

- **Bronze**: dado bruto, preservado intacto, com metadados de ingestão
  (`_ingestion_timestamp`, `_source_file`).
- **Silver**: limpeza e padronização conforme requisitos (ver tabela abaixo).
- **Gold**: agregações de negócio, faturamento por estado e demanda por período do dia.

Duas responsabilidades transversais dão suporte às três camadas:

- **`helpers.py`**: centraliza funções reutilizadas por todos os scripts do pipeline
  (configuração do ambiente Spark, leitura e escrita de Parquet), evitando duplicação
  de código entre bronze/silver/gold/main.

- **`validations.py`**: valida schema e integridade da chave primária antes de cada
  carga, em todas as camadas. Se uma camada gerar um schema divergente do esperado, ou
  a chave primária apresentar nulos/duplicatas, o pipeline interrompe a execução
  imediatamente, evitando propagar dado inválido para a próxima camada.

## Requisitos de limpeza aplicados (Silver)

| Coluna | Transformação |
|---|---|
| `order_date` | Remoção de pedidos entre 0h-5h; conversão de timestamp para date |
| `time_of_day` | Nova coluna: morning (5-12h), afternoon (12-18h), evening (18-24h) |
| `product` | Remoção de produtos "TV"; padronização em minúsculas |
| `category` | Padronização em minúsculas |
| `purchase_state` | Nova coluna, extraída do endereço de compra |

## Decisões técnicas importantes

- A extração de `time_of_day` acontece antes da conversão de `order_date`
  de timestamp para date, porque a informação de hora seria perdida após a conversão.
- O filtro de produtos "TV" acontece antes da padronização para minúsculas,
  pois o filtro busca o texto original.
- Optei por Parquet puro em vez de Delta Lake neste projeto, já que o pipeline
  é processado todo de uma vez e não exige updates incrementais. 
- Valores monetários usam `DecimalType` em vez de `double`, para evitar problemas
  de precisão e notação científica na exibição.
- A validação de qualidade de dados falha (fail-fast) em vez de apenas registrar um aviso, para garantir que nenhuma camada seja alimentada com dado
  fora do schema esperado ou com chave primária corrompida.

## Estrutura do projeto
``` 
voltmart-orders-pipeline/
├── data/
│ ├── raw/
│ ├── bronze/
│ ├── silver/
│ └── gold/
├── src/
│ ├── main.py
│ ├── helpers.py
│ ├── validations.py
│ ├── bronze.py
│ ├── silver.py
│ └── gold.py
├── tests/
│ ├── conftest.py
│ └── test_data_quality.py
```
## Como rodar

```bash
# Instalar dependências
pip install -r requirements.txt

# Rodar o pipeline completo (a partir da raiz do projeto)
python src/main.py

# Rodar os testes de qualidade de dados
pytest tests/ -v
```

## Requisitos de ambiente (Windows)

Este projeto foi desenvolvido e testado em Windows, exigindo configuração
adicional do Hadoop/winutils para o PySpark funcionar localmente:

- PySpark 3.5.8
- Java 17
- winutils.exe + hadoop.dll (Hadoop 3.3.6), configurados via `HADOOP_HOME`

## Testes de qualidade de dados

O projeto inclui testes automatizados que validam as regras de limpeza aplicadas
na camada Silver:

- Ausência de produtos "TV"
- Preenchimento correto de `time_of_day`
- Validade do formato de `purchase_state` (sigla de 2 caracteres)
- Padronização em minúsculas de `product` e `category`

## Validação de qualidade de dados

Além dos testes automatizados, o pipeline
valida a qualidade dos dados em tempo de execução, antes de cada carga:

- **Validação de schema**: confere se as colunas esperadas existem no DataFrame,
  com o tipo de dado correto.
- **Validação de chave primária**: confere ausência de nulos e duplicatas na(s)
  coluna(s) que identificam unicamente cada linha.

Essas validações rodam em bronze, silver e nas duas agregações da gold, e lançam uma
exceção (`ValueError`) caso encontrem divergência, interrompendo o pipeline antes que
um dado inválido chegue à próxima camada.

## Exemplos de resultado

### Camada Gold — Faturamento por estado / Demanda por periodo

![Faturamento por estado](imagens/Faturamento_por_estado.png)

![Demanda por período](imagens/Demanda_por_periodo.png)

### Testes de qualidade de dados

![Testes passando](imagens/testes.png)

### Validação de qualidade de dados em execução

![Validação de schema e chave primária](imagens/teste_qualidade_dados.png)


## Próximos passos (evolução futura)

- Migrar para Delta Lake para viabilizar upsert incremental e auditoria
- Orquestração com Airflow (atualmente executado manualmente via `main.py`)
- Adicionar uma terceira agregação Gold (ex: produto mais vendido por categoria)