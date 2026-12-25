-- Todos os dias entre o primeiro e o último voo, mesmo os que não tiveram voo.
with dias as (
    select explode(sequence(min(data), max(data))) as data
    from {{ ref('fato_voo') }}
)

select
    data,
    year(data) as ano,
    month(data) as mes,
    element_at(
        array('jan', 'fev', 'mar', 'abr', 'mai', 'jun', 'jul', 'ago', 'set', 'out', 'nov', 'dez'),
        month(data)
    ) as nome_mes,
    weekday(data) + 1 as numero_dia_semana,
    element_at(
        array('segunda', 'terça', 'quarta', 'quinta', 'sexta', 'sábado', 'domingo'),
        weekday(data) + 1
    ) as dia_semana
from dias
