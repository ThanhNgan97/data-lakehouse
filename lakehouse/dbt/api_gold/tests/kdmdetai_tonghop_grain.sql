select source_record_id
from {{ ref('fct_kdmdetai_tonghop') }}
group by source_record_id
having source_record_id is null
    or count(*) <> 1
    or count(source_record_checksum) <> count(*)
