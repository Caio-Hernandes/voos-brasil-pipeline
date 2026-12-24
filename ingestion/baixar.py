"""Baixa o arquivo de um mês do VRA (voos da ANAC) para data/.

Uso: python ingestion/baixar.py 2026-09
"""

import re
import shutil
import sys
from pathlib import Path
from urllib.request import urlopen

URL = "https://siros.anac.gov.br/siros/registros/diversos/vra/{ano}/VRA_{ano}_{mes}.csv"
PASTA = Path(__file__).resolve().parent.parent / "data"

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


def validar_cabecalho(caminho: Path) -> None:
    """Para a carga se a ANAC mudar as colunas, em vez de gravar dados trocados."""
    with caminho.open(encoding="utf-8-sig") as arquivo:
        colunas = arquivo.readline().rstrip("\r\n").split(";")
    # Codeshare só existe nos arquivos mais recentes.
    if colunas not in (COLUNAS, COLUNAS + ["Codeshare"]):
        raise ValueError(f"Cabeçalho inesperado em {caminho.name}: {colunas}")


def baixar(mes_referencia: str) -> Path:
    ano, mes = mes_referencia.split("-")
    destino = PASTA / f"VRA_{ano}_{mes}.csv"
    parcial = destino.with_suffix(".parcial")
    PASTA.mkdir(exist_ok=True)

    with urlopen(URL.format(ano=ano, mes=mes), timeout=60) as resposta:
        esperado = int(resposta.headers["Content-Length"])
        with parcial.open("wb") as arquivo:
            shutil.copyfileobj(resposta, arquivo)

    recebido = parcial.stat().st_size
    if recebido != esperado:
        raise OSError(f"Download incompleto: {recebido} de {esperado} bytes")

    validar_cabecalho(parcial)
    # O nome final só aparece com o arquivo completo e validado.
    parcial.replace(destino)
    return destino


if __name__ == "__main__":
    if len(sys.argv) != 2 or not re.fullmatch(r"20\d\d-(0[1-9]|1[0-2])", sys.argv[1]):
        sys.exit("Uso: python ingestion/baixar.py AAAA-MM")
    caminho = baixar(sys.argv[1])
    print(f"{caminho} ({caminho.stat().st_size:,} bytes)")
