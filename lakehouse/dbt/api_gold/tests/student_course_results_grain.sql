select source_record_id
from {{ ref('fct_student_course_results') }}
group by source_record_id
having source_record_id is null
    or count(*) <> 1
    or count(source_record_checksum) <> count(*)
