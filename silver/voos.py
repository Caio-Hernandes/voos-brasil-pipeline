"""Lê o CSV de um mês no Volume, limpa e grava a tabela silver.voos.

A tabela tem uma linha por etapa de voo. Nenhum voo é descartado aqui:
retornos, extras e cargueiros aconteceram, e quem analisa decide o que usar.

Parâmetros: AAAA-MM e o caminho do Volume.
"""

import sys

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

TEXTOS = {
    "Sigla ICAO Empresa Aérea": "empresa_icao",
    "Empresa Aérea": "empresa",
    "Número Voo": "numero_voo",
    "Código DI": "codigo_di",
    "Código Tipo Linha": "tipo_linha",
    "Sigla ICAO Aeroporto Origem": "origem_icao",
    "Descrição Aeroporto Origem": "origem",
    "Sigla ICAO Aeroporto Destino": "destino_icao",
    "Descrição Aeroporto Destino": "destino",
    "Situação Voo": "situacao",
    "Justificativa": "justificativa",
}
HORARIOS = {
    "Partida Prevista": "partida_prevista",
    "Partida Real": "partida_real",
    "Chegada Prevista": "chegada_prevista",
    "Chegada Real": "chegada_real",
}


def horario(coluna: str):
    # Os horários são de Brasília. TIMESTAMP_NTZ guarda sem fuso, para nada convertê-los.
    # Um valor inválido vira nulo em vez de derrubar a carga.
    return F.expr(f"try_to_timestamp(`{coluna}`, 'dd/MM/yyyy HH:mm')").cast("timestamp_ntz")


mes_referencia, volume = sys.argv[1:3]
arquivo = f"{volume}/VRA_{mes_referencia.replace('-', '_')}.csv"

spark = SparkSession.builder.getOrCreate()
bruto = spark.read.csv(arquivo, sep=";", header=True, encoding="UTF-8")

etapas = bruto.select(
    F.lit(mes_referencia).alias("mes_arquivo"),
    *[F.trim(F.col(f"`{original}`")).alias(nome) for original, nome in TEXTOS.items()],
    *[horario(original).alias(nome) for original, nome in HORARIOS.items()],
)

# O arquivo da ANAC repete alguns voos. Fica uma linha de cada, e "copias" guarda
# quantas havia, porque os números oficiais contam as repetidas.
voos = etapas.groupBy(etapas.columns).agg(F.count("*").alias("copias"))
voos.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable("workspace.silver.voos")

print("Linhas no arquivo:", bruto.count())
spark.table("workspace.silver.voos").agg(
    F.count("*").alias("voos"),
    F.sum("copias").alias("soma_copias"),
    F.count_if(F.col("partida_prevista").isNull()).alias("sem_horario_previsto"),
    F.count_if((F.col("situacao") == "REALIZADO") & F.col("chegada_real").isNull()).alias(
        "realizado_sem_chegada"
    ),
    F.count_if(F.col("chegada_real") < F.col("partida_real")).alias("chegada_antes_da_partida"),
).show()
print("Horários que não puderam ser convertidos:")
bruto.select(
    *[
        F.count_if(F.col(f"`{original}`").isNotNull() & horario(original).isNull()).alias(nome)
        for original, nome in HORARIOS.items()
    ]
).show()
