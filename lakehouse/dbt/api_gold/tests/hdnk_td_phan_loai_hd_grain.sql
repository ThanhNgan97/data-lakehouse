select source_record_id
from {{ ref('fct_hdnk_td_phan_loai_hd') }}
group by source_record_id
having source_record_id is null
    or count(*) <> 1
    or count(source_record_checksum) <> count(*)
