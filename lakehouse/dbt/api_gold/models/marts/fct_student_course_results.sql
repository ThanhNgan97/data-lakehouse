{{ config(alias=var('student_course_results_alias', 'student_course_results')) }}

select
    f_nam_hoc as academic_year,
    f_hoc_ky as semester,
    f_mamh as course_code,
    f_manh as section_code,
    f_diemchu as letter_grade,
    cast(1 as bigint) as total_records,
    record_id as source_record_id,
    updated_at as source_updated_at,
    _batch_id as source_batch_id,
    _record_checksum as source_record_checksum,
    cast(current_timestamp as timestamp(6) with time zone) as _gold_updated_at
from {{ source('silver', 'student_course_results') }}
