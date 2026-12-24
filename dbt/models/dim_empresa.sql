-- O nome da empresa muda com o tempo; vale o do arquivo mais recente.
select
    empresa_icao,
    max_by(empresa, mes_arquivo) as empresa
from {{ source('silver', 'voos') }}
group by empresa_icao
