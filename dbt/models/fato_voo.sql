-- Uma linha por etapa regular de passageiros com horário previsto:
-- o mesmo recorte dos percentuais oficiais da ANAC.
with voos as (
    select
        *,
        timestampdiff(minute, partida_prevista, partida_real) as atraso_partida_min,
        timestampdiff(minute, chegada_prevista, chegada_real) as atraso_chegada_min
    from {{ source('silver', 'voos') }}
    where codigo_di = '0'
      -- Os demais tipos são carga e correio. R, H e E só aparecem nos anos mais antigos.
      and tipo_linha in ('N', 'I', 'R', 'H', 'E')
      and partida_prevista is not null
)

select
    -- Um voo que começa no dia 30 pode ter etapas no dia 1º; a ANAC as conta no mês do arquivo.
    mes_arquivo,
    cast(partida_prevista as date) as data,
    empresa_icao,
    origem_icao,
    destino_icao,
    numero_voo,
    case tipo_linha
        when 'N' then 'Nacional'
        when 'I' then 'Internacional'
        when 'R' then 'Regional'
        when 'H' then 'Sub-regional'
        when 'E' then 'Especial'
    end as tipo_linha,
    hour(partida_prevista) as hora_partida_prevista,
    -- Atraso é mais de 30 minutos, a regra que reproduz os números da ANAC.
    case
        when situacao = 'CANCELADO' then 'Cancelado'
        -- De out/2015 a mar/2018, muitos voos realizados vêm sem horário real. Nos números
        -- oficiais, eles contam como não atrasados. Os minutos de atraso continuam nulos.
        when situacao = 'REALIZADO' and partida_real is null and chegada_real is null then 'Pontual'
        when atraso_partida_min is null or atraso_chegada_min is null then 'Sem informação'
        when atraso_partida_min > 30 and atraso_chegada_min > 30 then 'Atrasado'
        when atraso_partida_min > 30 then 'Recuperou o atraso'
        when atraso_chegada_min > 30 then 'Atrasou no caminho'
        else 'Pontual'
    end as situacao,
    atraso_partida_min,
    atraso_chegada_min,
    justificativa,
    copias
from voos
