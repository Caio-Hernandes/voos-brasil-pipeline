-- Compara o total de voos com as etapas previstas que a ANAC publicou (Anexo II).
-- Junho de 2010 aceita 5% porque faltam rotas no arquivo de voos da própria ANAC.
-- O teste falha se alguma linha voltar.
with nossos as (
    select mes_arquivo, count(*) as voos
    from {{ ref('fato_voo') }}
    group by mes_arquivo
)

select oficiais.mes_arquivo, oficiais.etapas, nossos.voos
from {{ ref('totais_oficiais') }} as oficiais
left join nossos on nossos.mes_arquivo = oficiais.mes_arquivo
where nossos.voos is null
   or abs(nossos.voos - oficiais.etapas) > oficiais.etapas * oficiais.tolerancia_pct / 100
