-- A soma da tabela mensal tem de ser igual ao fato_voo em cada mês e situação.
-- O teste falha se alguma linha voltar.
with fato as (
    select to_date(concat(mes_arquivo, '-01')) as mes, situacao, count(*) as voos
    from {{ ref('fato_voo') }}
    group by all
),

mensal as (
    select mes, situacao, sum(voos) as voos
    from {{ ref('fato_voo_mensal') }}
    group by all
)

select mes, situacao, fato.voos as no_fato, mensal.voos as no_mensal
from fato
full outer join mensal using (mes, situacao)
where fato.voos is distinct from mensal.voos
