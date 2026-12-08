select source_record_id
from {{ ref('fct_dgrl_kq_cap_th_tonghop') }}
group by source_record_id
having source_record_id is null
    or count(*) <> 1
    or count(source_record_checksum) <> count(*)
