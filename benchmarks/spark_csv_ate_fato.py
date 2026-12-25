"""Mede no Databricks a transformação completa: dos CSVs do Volume até o fato_voo.

Usa as mesmas colunas e conversões de silver/voos.py e grava no schema workspace.benchmark.
É enviado pelo script rodar_spark.py.

Parâmetros: a pasta do projeto no workspace e o caminho do Volume.
"""

import sys
import time

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

projeto, volume = sys.argv[1:3]
sys.path.insert(0, f"{projeto}/silver")
from voos import COLUNAS_DO_ARQUIVO, HORARIOS, TEXTOS, horario

spark = SparkSession.builder.getOrCreate()
spark.sql("create schema if not exists workspace.benchmark")
inicio = time.perf_counter()

etapas = spark.read.csv(
    f"{volume}/VRA_*.csv",
    schema=", ".join(f"{coluna} string" for coluna in COLUNAS_DO_ARQUIVO),
    sep=";",
    header=True,
    encoding="UTF-8",
).select(
    F.regexp_replace(
        F.regexp_extract("_metadata.file_name", r"VRA_(\d{4}_\d{2})", 1), "_", "-"
    ).alias("mes_arquivo"),
    *[F.trim(coluna).alias(coluna) for coluna in TEXTOS],
    *[horario(coluna).alias(coluna) for coluna in HORARIOS],
)
voos = etapas.groupBy(etapas.columns).agg(F.count("*").alias("copias"))
voos.write.mode("overwrite").saveAsTable("workspace.benchmark.voos")
silver = time.perf_counter() - inicio

with open(f"{projeto}/dbt/models/fato_voo.sql", encoding="utf-8") as arquivo:
    modelo = arquivo.read().replace("{{ source('silver', 'voos') }}", "workspace.benchmark.voos")
spark.sql(f"create or replace table workspace.benchmark.fato_voo as {modelo}")
total = time.perf_counter() - inicio

print(f"CSV até voos: {silver:.1f} s | voos até fato: {total - silver:.1f} s | total: {total:.1f} s")
spark.table("workspace.benchmark.fato_voo").groupBy("situacao").count().orderBy(F.desc("count")).show()
