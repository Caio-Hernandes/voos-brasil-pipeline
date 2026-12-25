"""Baixa para o Volume os arquivos do VRA (voos da ANAC) novos ou alterados.

Parâmetros: os meses (AAAA-MM separados por vírgula, ou "todos") e o caminho do Volume.

A tabela bronze.arquivos guarda o ETag de cada mês, um código do servidor da ANAC que
muda quando o arquivo é regravado. Se o ETag é o mesmo, o arquivo não é baixado de novo.
"""

import re
import shutil
import sys
from concurrent.futures import ThreadPoolExecutor
from datetime import date
from pathlib import Path
from urllib.error import HTTPError
from urllib.request import Request, urlopen

URL = "https://siros.anac.gov.br/siros/registros/diversos/vra/{ano}/VRA_{ano}_{mes}.csv"
PRIMEIRO_ANO = 2010  # antes disso falta a chegada real na maioria dos voos
DOWNLOADS_SIMULTANEOS = 4

COLUNAS = [
    "Sigla ICAO Empresa Aérea", "Empresa Aérea", "Número Voo", "Código DI",
    "Código Tipo Linha", "Modelo Equipamento", "Número de Assentos",
    "Sigla ICAO Aeroporto Origem", "Descrição Aeroporto Origem",
    "Partida Prevista", "Partida Real",
    "Sigla ICAO Aeroporto Destino", "Descrição Aeroporto Destino",
    "Chegada Prevista", "Chegada Real",
    "Situação Voo", "Justificativa", "Referência",
    "Situação Partida", "Situação Chegada",
]


def listar_meses(parametro: str, hoje: date) -> list[str]:
    if parametro == "todos":
        meses = [f"{a}-{m:02}" for a in range(PRIMEIRO_ANO, hoje.year + 1) for m in range(1, 13)]
        return [mes for mes in meses if mes <= f"{hoje:%Y-%m}"]
    meses = [mes.strip() for mes in parametro.split(",")]
    for mes in meses:
        if not re.fullmatch(r"20[1-9]\d-(0[1-9]|1[0-2])", mes):
            raise ValueError(f"Mês inválido: {mes!r}. Use AAAA-MM, a partir de {PRIMEIRO_ANO}.")
    return meses


def montar_url(mes_arquivo: str) -> str:
    ano, mes = mes_arquivo.split("-")
    return URL.format(ano=ano, mes=mes)


def consultar_etag(mes_arquivo: str) -> str | None:
    """Pergunta o ETag sem baixar o arquivo. Devolve None se o mês não foi publicado."""
    try:
        with urlopen(Request(montar_url(mes_arquivo), method="HEAD"), timeout=60) as resposta:
            return resposta.headers["ETag"]
    except HTTPError as erro:
        if erro.code == 404:
            return None
        raise


def validar_cabecalho(caminho: Path) -> None:
    """Para a carga se a ANAC mudar as colunas, em vez de gravar dados trocados."""
    with caminho.open(encoding="utf-8-sig") as arquivo:
        colunas = arquivo.readline().rstrip("\r\n").split(";")
    # Codeshare só existe nos arquivos mais recentes.
    if colunas not in (COLUNAS, COLUNAS + ["Codeshare"]):
        raise ValueError(f"Cabeçalho inesperado em {caminho.name}: {colunas}")


def baixar(mes_arquivo: str, pasta: Path) -> str:
    """Baixa um mês e devolve o ETag do arquivo baixado."""
    destino = pasta / f"VRA_{mes_arquivo.replace('-', '_')}.csv"
    parcial = destino.with_suffix(".parcial")

    with urlopen(montar_url(mes_arquivo), timeout=60) as resposta:
        esperado = int(resposta.headers["Content-Length"])
        etag = resposta.headers["ETag"]
        with parcial.open("wb") as arquivo:
            shutil.copyfileobj(resposta, arquivo)

    recebido = parcial.stat().st_size
    if recebido != esperado:
        raise OSError(f"Download incompleto: {recebido} de {esperado} bytes")

    validar_cabecalho(parcial)
    # O nome final só aparece com o arquivo completo e validado.
    parcial.replace(destino)
    return etag


def main() -> None:
    from pyspark.sql import SparkSession

    meses = listar_meses(sys.argv[1], date.today())
    pasta = Path(sys.argv[2])

    spark = SparkSession.builder.getOrCreate()
    spark.sql("""
        create table if not exists workspace.bronze.arquivos (
            mes_arquivo string,
            etag string,
            baixado_em timestamp,
            processado_em timestamp
        )
    """)
    registrados = {
        linha.mes_arquivo: linha.etag for linha in spark.table("workspace.bronze.arquivos").collect()
    }

    with ThreadPoolExecutor(DOWNLOADS_SIMULTANEOS) as executor:
        etags = dict(zip(meses, executor.map(consultar_etag, meses)))
        alterados = [mes for mes in meses if etags[mes] and etags[mes] != registrados.get(mes)]
        downloads = {mes: executor.submit(baixar, mes, pasta) for mes in alterados}

    # Registra os que deram certo antes de falhar, para a próxima execução não repeti-los.
    baixados = [(mes, d.result()) for mes, d in downloads.items() if not d.exception()]
    if baixados:
        spark.createDataFrame(baixados, "mes_arquivo string, etag string").createOrReplaceTempView("baixados")
        spark.sql("""
            merge into workspace.bronze.arquivos a
            using baixados b on a.mes_arquivo = b.mes_arquivo
            when matched then update set
                etag = b.etag, baixado_em = current_timestamp(), processado_em = null
            when not matched then insert (mes_arquivo, etag, baixado_em)
                values (b.mes_arquivo, b.etag, current_timestamp())
        """)

    nao_publicados = [mes for mes in meses if etags[mes] is None]
    print(f"Verificados: {len(meses)} | baixados: {len(baixados)} | não publicados: {nao_publicados}")

    falhas = {mes: d.exception() for mes, d in downloads.items() if d.exception()}
    if falhas:
        raise RuntimeError(f"Falha ao baixar: {falhas}")


if __name__ == "__main__":
    main()
