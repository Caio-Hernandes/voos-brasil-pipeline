"""Limpa os meses baixados e ainda não processados e os grava na tabela silver.voos.

A tabela tem uma linha por etapa de voo. Nenhum voo é descartado aqui:
retornos, extras e cargueiros aconteceram, e quem analisa decide o que usar.

Parâmetro: o caminho do Volume.
"""

import sys

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

# Na ordem do arquivo; a etapa de download já conferiu o cabeçalho.
# "codeshare" só existe nos arquivos mais recentes. Nos outros, o Spark preenche com nulo.
COLUNAS_DO_ARQUIVO = [
    "empresa_icao", "empresa", "numero_voo", "codigo_di", "tipo_linha",
    "modelo_equipamento", "assentos",
    "origem_icao", "origem", "partida_prevista", "partida_real",
    "destino_icao", "destino", "chegada_prevista", "chegada_real",
    "situacao", "justificativa", "referencia",
    "situacao_partida", "situacao_chegada", "codeshare",
]
TEXTOS = [
    "empresa_icao", "empresa", "numero_voo", "codigo_di", "tipo_linha",
    "origem_icao", "origem", "destino_icao", "destino", "situacao", "justificativa",
]
HORARIOS = ["partida_prevista", "partida_real", "chegada_prevista", "chegada_real"]


def horario(coluna: str):
    # Os horários são de Brasília. TIMESTAMP_NTZ guarda sem fuso, para nada convertê-los.
    # Um valor inválido vira nulo em vez de derrubar a carga.
    return F.expr(f"try_to_timestamp({coluna}, 'dd/MM/yyyy HH:mm')").cast("timestamp_ntz")


def main() -> None:
    volume = sys.argv[1]
    spark = SparkSession.builder.getOrCreate()

    pendentes = spark.table("workspace.bronze.arquivos").where("processado_em is null").collect()
    if not pendentes:
        print("Nenhum mês novo ou alterado.")
        return
    meses = sorted(linha.mes_arquivo for linha in pendentes)

    bruto = spark.read.csv(
        [f"{volume}/VRA_{mes.replace('-', '_')}.csv" for mes in meses],
        schema=", ".join(f"{coluna} string" for coluna in COLUNAS_DO_ARQUIVO),
        sep=";",
        header=True,
        encoding="UTF-8",
    ).withColumn(
        "mes_arquivo",
        F.regexp_replace(F.regexp_extract("_metadata.file_name", r"VRA_(\d{4}_\d{2})", 1), "_", "-"),
    )

    etapas = bruto.select(
        "mes_arquivo",
        *[F.trim(coluna).alias(coluna) for coluna in TEXTOS],
        *[horario(coluna).alias(coluna) for coluna in HORARIOS],
    )

    # O arquivo da ANAC repete alguns voos. Fica uma linha de cada, e "copias" guarda quantas havia.
    voos = etapas.groupBy(etapas.columns).agg(F.count("*").alias("copias"))

    # Troca só os meses processados, em uma única operação: ou todos mudam, ou nenhum.
    spark.sql("""
        create table if not exists workspace.silver.voos (
            mes_arquivo string,
            empresa_icao string, empresa string, numero_voo string, codigo_di string, tipo_linha string,
            origem_icao string, origem string, destino_icao string, destino string,
            situacao string, justificativa string,
            partida_prevista timestamp_ntz, partida_real timestamp_ntz,
            chegada_prevista timestamp_ntz, chegada_real timestamp_ntz,
            copias bigint
        )
    """)
    lista_de_meses = ", ".join(f"'{mes}'" for mes in meses)
    filtro = f"mes_arquivo in ({lista_de_meses})"
    voos.write.mode("overwrite").option("replaceWhere", filtro).saveAsTable("workspace.silver.voos")

    rejeitado = [F.col(coluna).isNotNull() & horario(coluna).isNull() for coluna in HORARIOS]
    no_arquivo = bruto.groupBy("mes_arquivo").agg(
        F.count("*").alias("linhas_no_arquivo"),
        F.sum(sum(condicao.cast("int") for condicao in rejeitado)).alias("horarios_rejeitados"),
    )
    na_tabela = (
        spark.table("workspace.silver.voos")
        .where(filtro)
        .groupBy("mes_arquivo")
        .agg(
            F.count("*").alias("voos"),
            F.sum("copias").alias("soma_copias"),
            F.count_if(F.col("partida_prevista").isNull()).alias("sem_horario_previsto"),
            F.count_if((F.col("situacao") == "REALIZADO") & F.col("chegada_real").isNull()).alias(
                "realizado_sem_chegada"
            ),
            F.count_if(F.col("chegada_real") < F.col("partida_real")).alias("chegada_antes_da_partida"),
        )
    )
    relatorio = no_arquivo.join(na_tabela, "mes_arquivo", "full").orderBy("mes_arquivo")
    relatorio.show(len(meses), False)

    vazios = set(meses) - {linha.mes_arquivo for linha in relatorio.select("mes_arquivo").collect()}
    if vazios:
        print("ATENÇÃO: arquivos sem nenhum voo:", sorted(vazios))

    # Só agora os meses contam como processados. Se algo falhar antes, a próxima execução os refaz.
    spark.sql(f"update workspace.bronze.arquivos set processado_em = current_timestamp() where {filtro}")


if __name__ == "__main__":
    main()
