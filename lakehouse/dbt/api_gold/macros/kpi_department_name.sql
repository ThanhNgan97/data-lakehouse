{% macro kpi_department_name(column) %}
case {{ column }}
    when 'ĐT' then 'Phòng Đào tạo'
    when 'PM' then 'Trung tâm Phần mềm (mảng dự án/phát triển phần mềm)'
    when 'QTCL' then 'Bộ phận Quản trị Chất lượng'
    when 'VP' then 'Văn phòng'
    when 'RD' then 'Phòng Nghiên cứu & Phát triển (R&D)'
    when 'HT' then 'Phòng Hạ tầng - An ninh mạng (QTANM)'
    else cast(null as varchar)
end
{% endmacro %}
