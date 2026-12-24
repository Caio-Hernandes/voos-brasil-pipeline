-- A ANAC publicou 80.322 etapas previstas em setembro de 2026.
-- Ela conta os registros repetidos, por isso a soma de "copias".
-- O teste falha se alguma linha voltar.
select sum(copias) as etapas
from {{ ref('fato_voo') }}
where mes_arquivo = '2026-09'
having sum(copias) <> 80322
