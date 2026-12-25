import sys
from datetime import date
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).parent.parent / "ingestion"))
import baixar


def test_todos_vai_de_2010_ate_o_mes_atual():
    meses = baixar.listar_meses("todos", date(2026, 3, 15))
    assert meses[0] == "2010-01"
    assert meses[-1] == "2026-03"
    assert len(meses) == 16 * 12 + 3


def test_lista_de_meses():
    assert baixar.listar_meses("2010-01, 2026-09", date(2026, 10, 1)) == ["2010-01", "2026-09"]


@pytest.mark.parametrize("parametro", ["2026-13", "2009-12", "2026-9", "", "2026-09,"])
def test_mes_invalido(parametro):
    with pytest.raises(ValueError, match="Mês inválido"):
        baixar.listar_meses(parametro, date(2026, 10, 1))


@pytest.mark.parametrize("extra", [[], ["Codeshare"]])
def test_aceita_os_dois_cabecalhos_conhecidos(tmp_path, extra):
    arquivo = tmp_path / "vra.csv"
    arquivo.write_text(";".join(baixar.COLUNAS + extra) + "\r\n", encoding="utf-8")
    baixar.validar_cabecalho(arquivo)


def test_recusa_colunas_fora_de_ordem(tmp_path):
    arquivo = tmp_path / "vra.csv"
    arquivo.write_text(";".join(reversed(baixar.COLUNAS)) + "\n", encoding="utf-8")
    with pytest.raises(ValueError, match="Cabeçalho inesperado"):
        baixar.validar_cabecalho(arquivo)
