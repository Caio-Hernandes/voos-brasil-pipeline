-- Usada duas vezes pelo fato: como origem e como destino.
-- A descrição do aeroporto muda com o tempo; vale a do arquivo mais recente.
with aeroportos as (
    select origem_icao as aeroporto_icao, origem as aeroporto, mes_arquivo
    from {{ source('silver', 'voos') }}
    union all
    select destino_icao, destino, mes_arquivo
    from {{ source('silver', 'voos') }}
)

select
    aeroporto_icao,
    max_by(aeroporto, mes_arquivo) as aeroporto
from aeroportos
group by aeroporto_icao
