-- O fato_voo somado por mês, para o Power BI importar pouco mais de um décimo das linhas.
select
    -- Primeiro dia do mês em que a ANAC conta o voo, para ligar com a dim_data.
    to_date(concat(mes_arquivo, '-01')) as mes,
    empresa_icao,
    origem_icao,
    destino_icao,
    concat(origem_icao, ' → ', destino_icao) as rota,
    hora_partida_prevista,
    situacao,
    count(*) as voos
from {{ ref('fato_voo') }}
group by all
