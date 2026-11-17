"""Owned KPI API dashboard bundle and non-destructive UUID-based import.
No deletion or CLI fallback. Live import requires application KPI ownership.
"""
import json
import io
from copy import deepcopy
from datetime import datetime, timezone
import os
from pathlib import Path
import re
import zipfile
import requests
import yaml
from dbt_gold_contract import KPI_OUTPUTS
from superset_dynamic_provisioner import get_deterministic_uuid, build_chart_table, build_chart_kpi, build_chart_bar

SLUG="kpi-cusc-api"
TITLE="Theo dõi kết quả thực hiện KPI CUSC"
DATABASE_UUID=get_deterministic_uuid("api.kpi.database")
COLUMNS={
 "kpi_tong_hop_don_vi":["quy_danh_gia","nhom_don_vi","tong_chi_tieu_danh_gia","so_chi_tieu_dat","so_chi_tieu_khong_dat","ty_le_hoan_thanh_phan_tram","health_status","risk_score"],
 "kpi_chi_tiet_dashboard":["ma_chi_tieu","nhom_don_vi","quy_danh_gia","noi_dung_muc_tieu","muc_dang_ky","muc_dat","muc_dat_numeric","ket_qua_he_thong"],
 "kpi_so_sanh_ky":["ma_chi_tieu","nhom_don_vi","quy_danh_gia","muc_dat_numeric","quy_danh_gia_ky_truoc","tang_truong_phan_tram"],
 "dm_chi_tieu":["ma_chi_tieu","nhom_don_vi","noi_dung_muc_tieu","ky_dau_tien_xuat_hien","ky_gan_nhat_cap_nhat"],
 "kpi_du_doan_tuong_lai":["ma_chi_tieu","nhom_don_vi","quy_hien_tai","muc_dat_hien_tai","quy_du_doan","muc_dat_du_doan","avg_growth_pct"]}


LABELS = {
    "quy_danh_gia": "Kỳ đánh giá", "nhom_don_vi": "Mã phòng ban",
    "tong_chi_tieu_danh_gia": "Chỉ tiêu được đánh giá", "so_chi_tieu_dat": "Chỉ tiêu đạt",
    "so_chi_tieu_khong_dat": "Chỉ tiêu không đạt", "ty_le_hoan_thanh_phan_tram": "Tỷ lệ đạt (%)",
    "health_status": "Trạng thái theo quy tắc hệ thống", "risk_score": "Điểm rủi ro hệ thống",
    "ma_chi_tieu": "Mã chỉ tiêu", "noi_dung_muc_tieu": "Nội dung mục tiêu",
    "muc_dang_ky": "Mức đăng ký", "muc_dat": "Kết quả thực tế", "muc_dat_numeric": "Giá trị thực tế",
    "ket_qua_he_thong": "Kết quả đánh giá", "nguyen_nhan": "Nguyên nhân",
    "hanh_dong_khac_phuc": "Hành động khắc phục", "ten_phong_ban": "Phòng ban",
    "quy_danh_gia_ky_truoc": "Kỳ trước", "tang_truong_phan_tram": "Thay đổi so với kỳ trước (%)",
    "ky_dau_tien_xuat_hien": "Kỳ đầu tiên", "ky_gan_nhat_cap_nhat": "Kỳ cập nhật gần nhất",
    "quy_hien_tai": "Kỳ quan sát gần nhất", "quy_du_doan": "Kỳ dự báo",
    "muc_dat_hien_tai": "Giá trị gần nhất", "muc_dat_du_doan": "Giá trị ước tính WMA",
    "avg_growth_pct": "Thay đổi ước tính WMA (%)",
}
PALETTE = {"Đạt": "#16856B", "Không đạt": "#CB4B50", "Tỷ lệ đạt (%)": "#168B9C"}
EVALUATED = "SUM(tong_chi_tieu_danh_gia)"
PASSED = "SUM(so_chi_tieu_dat)"
FAILED = "SUM(so_chi_tieu_khong_dat)"
RATE = "100.0 * SUM(so_chi_tieu_dat) / NULLIF(SUM(tong_chi_tieu_danh_gia), 0)"


def sql_metric(expression, label):
    return dict(expressionType="SQL", sqlExpression=expression, hasCustomLabel=True, label=label)


def bundle(latest_quarter):
    if not re.fullmatch(r"Q[1-4]/[0-9]{4}", latest_quarter):
        raise ValueError("Invalid default quarter")
    datasets = []
    for name in KPI_OUTPUTS:
        columns = list(COLUMNS[name])
        if name == 'kpi_chi_tiet_dashboard':
            columns += ['ten_phong_ban', 'nguyen_nhan', 'hanh_dong_khac_phuc']
        datasets.append(dict(table_name=name, schema="gold",
            uuid=get_deterministic_uuid("api.kpi.dataset." + name), database_uuid=DATABASE_UUID,
            version="1.0.0", columns=[dict(column_name=c, verbose_name=LABELS[c],
                type="DOUBLE" if c.endswith('_numeric') or c in ('avg_growth_pct', 'muc_dat_du_doan',
                    'muc_dat_hien_tai', 'risk_score', 'ty_le_hoan_thanh_phan_tram', 'tang_truong_phan_tram')
                else 'BIGINT' if c in ('tong_chi_tieu_danh_gia', 'so_chi_tieu_dat', 'so_chi_tieu_khong_dat')
                else 'VARCHAR', groupby=True, filterable=True, is_dttm=False) for c in columns],
            metrics=[dict(metric_name="count", expression="COUNT(*)", metric_type="count")]))
    by_name = {d['table_name']: d['uuid'] for d in datasets}
    charts = []
    for key, title, expression, color, fmt in [
        ('evaluated', 'Chỉ tiêu được đánh giá', EVALUATED, '#203B60', ',.0f'),
        ('passed', 'Chỉ tiêu đạt', PASSED, '#16856B', ',.0f'),
        ('failed', 'Chỉ tiêu không đạt', FAILED, '#CB4B50', ',.0f'),
        ('rate', 'Tỷ lệ đạt (%)', RATE, '#168B9C', ',.1f'),
    ]:
        chart, uid = build_chart_kpi('api_kpi_' + key, by_name['kpi_tong_hop_don_vi'],
            key, title, sql_expression=expression, y_axis_format=fmt)
        chart['slice_name'] = title
        chart['description'] = 'Theo kỳ và phòng ban đang chọn. Loại chỉ tiêu chưa đến kỳ đánh giá; không có dữ liệu hiển thị N/A.'
        chart['params'].update(header_font_size=0.30, subheader='Trong phạm vi bộ lọc', color_picker={'r': int(color[1:3],16), 'g': int(color[3:5],16), 'b': int(color[5:7],16), 'a': 1})
        charts.append((chart, uid))
    for key, title, metrics in [
        ('unit_rate', 'Tỷ lệ chỉ tiêu đạt theo phòng ban (%)', [sql_metric(RATE, 'Tỷ lệ đạt (%)')]),
        ('unit_results', 'Số chỉ tiêu đạt và không đạt theo phòng ban', [sql_metric(PASSED, 'Đạt'), sql_metric(FAILED, 'Không đạt')]),
    ]:
        chart, uid = build_chart_bar('api_kpi_' + key, by_name['kpi_tong_hop_don_vi'],
            'nhom_don_vi', 'Phòng ban', 'so_chi_tieu_dat', 'Đạt', is_top_10=False)
        chart['slice_name'] = title
        chart['description'] = 'Chỉ các chỉ tiêu đã đến kỳ đánh giá; mã phòng ban được giải thích ở đầu báo cáo.'
        chart['params'].update(metrics=metrics, show_legend=True, legendType='scroll',
            color_scheme='supersetColors', y_axis_format=',.1f' if key=='unit_rate' else ',.0f',
            y_axis_bounds=[0,100] if key=='unit_rate' else [0,None], row_limit=1000)
        charts.append((chart, uid))
    tables = [
        ('actions', 'kpi_chi_tiet_dashboard', 'Chỉ tiêu không đạt — nguyên nhân và hành động',
            ['ma_chi_tieu','ten_phong_ban','noi_dung_muc_tieu','muc_dang_ky','muc_dat','nguyen_nhan','hanh_dong_khac_phuc']),
        ('details', 'kpi_chi_tiet_dashboard', 'Tra cứu kết quả từng chỉ tiêu',
            ['ma_chi_tieu','ten_phong_ban','quy_danh_gia','noi_dung_muc_tieu','muc_dang_ky','muc_dat','ket_qua_he_thong']),
        ('history', 'kpi_so_sanh_ky', 'Diễn biến chỉ tiêu qua các kỳ — chọn mã chỉ tiêu để đối chiếu',
            ['ma_chi_tieu','nhom_don_vi','quy_danh_gia','muc_dat_numeric','quy_danh_gia_ky_truoc','tang_truong_phan_tram']),
        ('forecast', 'kpi_du_doan_tuong_lai', 'Ước tính kỳ tiếp theo — WMA', COLUMNS['kpi_du_doan_tuong_lai']),
        ('dictionary', 'dm_chi_tieu', 'Danh mục chỉ tiêu và phạm vi dữ liệu', COLUMNS['dm_chi_tieu']),
    ]
    for key, table, title, columns in tables:
        chart, uid = build_chart_table('api_kpi_business_' + key, by_name[table], columns, title)
        chart['slice_name'] = title
        chart['description'] = 'Không cộng hoặc lấy trung bình giá trị các chỉ tiêu khác đơn vị đo. N/A là chưa có giá trị, không phải số 0.'
        chart['params'].update(server_page_length=10, page_length=10, column_config={
            c: {'d3NumberFormat': ',.2f'} for c in columns if c in ('muc_dat_numeric','muc_dat_hien_tai','muc_dat_du_doan','avg_growth_pct','tang_truong_phan_tram')})
        if key == 'actions':
            chart['params']['adhoc_filters'] = [dict(expressionType='SIMPLE', subject='ket_qua_he_thong',
                operator='==', comparator='KHÔNG ĐẠT', clause='WHERE', isExtra=False, sqlExpression=None,
                filterOptionName='filter_kpi_failed')]
        charts.append((chart, uid))
    position = {'DASHBOARD_VERSION_KEY':'v2', 'ROOT_ID':{'id':'ROOT_ID','type':'ROOT','children':['GRID_ID']},
        'GRID_ID':{'id':'GRID_ID','type':'GRID','parents':['ROOT_ID'],'children':[]}}
    def row(name, children):
        rid='ROW-'+name
        position['GRID_ID']['children'].append(rid)
        position[rid]=dict(id=rid,type='ROW',parents=['ROOT_ID','GRID_ID'],children=list(children),meta={'background':'BACKGROUND_TRANSPARENT'})
        return rid
    def note(name, text):
        child='NOTE-'+name; rid=row('note-'+name,[child])
        position[child]=dict(id=child,type='MARKDOWN',parents=['ROOT_ID','GRID_ID',rid],children=[],
            meta=dict(code=text,width=12,height=18))
    def chart_row(name, indices, height):
        rid=row(name,['CHART-'+str(i+1) for i in indices])
        for i in indices:
            chart, uid=charts[i]; child='CHART-'+str(i+1)
            position[child]=dict(id=child,type='CHART',parents=['ROOT_ID','GRID_ID',rid],children=[],
                meta=dict(chartId=i+1,uuid=uid,width=12//len(indices),height=height,sliceName=chart['slice_name']))
    note('intro', '## Theo dõi kết quả thực hiện KPI CUSC\n'
        '**Phạm vi mặc định: '+latest_quarter+'** — các ô tổng quan chỉ tính chỉ tiêu được đánh giá trong kỳ và phòng ban đang chọn. '
        'Kỳ mới nhất có thể chưa đủ dữ liệu của tất cả phòng ban; số nhỏ không có nghĩa là toàn bộ danh mục chỉ có bấy nhiêu chỉ tiêu.\n\n'
        '**Mã phòng ban:** VP · Văn phòng; PM · Trung tâm Phần mềm; HT · Hạ tầng – An ninh mạng; QTCL · Quản trị Chất lượng; ĐT · Đào tạo; RD · Nghiên cứu & Phát triển. '
        '**Dữ liệu hiện tại là dữ liệu mô phỏng kiểm thử, không dùng để đánh giá hiệu suất thực tế.**')
    chart_row('overview',range(4),18)
    chart_row('departments',[4,5],40)
    chart_row('actions',[6],42)
    chart_row('details',[7],42)
    note('history','### Đối chiếu và dự báo\n'
        'Ba bảng dưới **không chịu bộ lọc kỳ đánh giá**: lịch sử hiển thị các kỳ, dự báo lấy kỳ gần nhất riêng của từng chỉ tiêu, danh mục mô tả toàn bộ phạm vi. '
        'Bộ lọc phòng ban áp dụng toàn báo cáo; bộ lọc mã chỉ tiêu chỉ áp dụng các bảng tra cứu. '
        'Tăng/giảm chưa đồng nghĩa tốt/xấu; cần đối chiếu mục tiêu và đơn vị đo của từng chỉ tiêu.')
    chart_row('history',[8],42)
    note('forecast','**WMA là ước tính theo lịch sử, không phải cam kết kết quả.** '
        'Đọc cùng kỳ quan sát và kỳ dự báo trên từng dòng. N/A là thiếu giá trị; tăng trưởng WMA bằng 0 cũng có thể do không có lịch sử tăng trưởng hợp lệ.')
    chart_row('forecast',[9],42)
    chart_row('dictionary',[10],38)
    def native_filter(fid,name,targets,excluded,multi=True,default=None):
        return dict(id='NATIVE_FILTER-api-kpi-'+fid,name=name,filterType='filter_select',type='NATIVE_FILTER',
            targets=targets,cascadeParentIds=[],controlValues=dict(multiSelect=multi,enableEmptyFilter=default is None,searchAllOptions=True),
            defaultDataMask=default or dict(extraFormData={},filterState={}),
            scope=dict(rootPath=['ROOT_ID'],excluded=excluded),chartsInScope=[i for i in range(1,12) if i not in excluded],tabsInScope=[])
    quarter=native_filter('quarter','Kỳ đánh giá',
        [dict(datasetUuid=by_name[t],column={'name':'quy_danh_gia'}) for t in ('kpi_tong_hop_don_vi','kpi_chi_tiet_dashboard')],
        [9,10,11],False,dict(extraFormData=dict(filters=[dict(col='quy_danh_gia',op='IN',val=[latest_quarter])]),
            filterState=dict(value=[latest_quarter],label=latest_quarter)))
    unit=native_filter('unit','Phòng ban', [dict(datasetUuid=d['uuid'],column={'name':'nhom_don_vi'}) for d in datasets],[])
    indicator=native_filter('indicator','Mã chỉ tiêu — bảng tra cứu',
        [dict(datasetUuid=d['uuid'],column={'name':'ma_chi_tieu'}) for d in datasets if d['table_name']!='kpi_tong_hop_don_vi'],list(range(1,7)))
    dashboard=dict(dashboard_title=TITLE,slug=SLUG,uuid=get_deterministic_uuid('api.kpi.dashboard'),version='1.0.0',published=True,
        description='Theo dõi KPI theo kỳ và phòng ban; tỷ lệ đạt = tổng chỉ tiêu đạt / tổng được đánh giá. WMA heuristic: ước tính theo lịch sử, không bảo đảm độ chính xác. Dữ liệu mô phỏng kiểm thử.',
        position=position,metadata=dict(native_filter_configuration=[quarter,unit,indicator],color_scheme='supersetColors',
            label_colors=PALETTE,refresh_frequency=0),
        css='.dashboard-content {background:#F3F6FA;} .dashboard-component-chart-holder {border-radius:12px; box-shadow:0 2px 8px rgba(32,59,96,.06);} .dashboard-component-header {color:#203B60;}')
    database=dict(database_name='KPI API Trino',sqlalchemy_uri=os.environ.get('SUPERSET_KPI_TRINO_URI','trino://superset@trino:8080/lakehouse/gold'),uuid=DATABASE_UUID,version='1.0.0',expose_in_sqllab=False,allow_ctas=False,allow_cvas=False,allow_dml=False,allow_file_upload=False,extra={})
    return dict(database=database,datasets=datasets,charts=charts,dashboard=dashboard)


def package(value, path):
    path=Path(path);path.parent.mkdir(parents=True,exist_ok=True)
    with zipfile.ZipFile(path,'w',zipfile.ZIP_DEFLATED) as z:
        def write(name,value):z.writestr('kpi_api_export/'+name,yaml.safe_dump(value,sort_keys=False,allow_unicode=True))
        write('metadata.yaml',dict(version='1.0.0',type='Dashboard',timestamp=datetime.now(timezone.utc).isoformat()))
        write('databases/KPI_API_Trino.yaml',value['database'])
        for dataset in value['datasets']:write('datasets/KPI_API_Trino/'+dataset['table_name']+'.yaml',dataset)
        for chart,uid in value['charts']:write('charts/'+uid+'.yaml',chart)
        write('dashboards/'+SLUG+'.yaml',value['dashboard'])
    return path


def session():
    base=os.environ.get('SUPERSET_URL','http://superset:8088').rstrip('/')
    username=os.environ.get('SUPERSET_ADMIN_USERNAME')
    password=os.environ.get('SUPERSET_ADMIN_PASSWORD')
    if not username or not password:raise RuntimeError('Explicit Superset credentials are required')
    client=requests.Session()
    response=client.post(base+'/api/v1/security/login',json=dict(username=username,password=password,provider='db',refresh=True),timeout=20)
    response.raise_for_status();client.headers.update(Authorization='Bearer '+response.json()['access_token'])
    csrf=client.get(base+'/api/v1/security/csrf_token/',timeout=20);csrf.raise_for_status()
    client.headers.update({'X-CSRFToken':csrf.json()['result'],'Referer':base+'/'})
    return client,base


def find(client,base,resource,column,value):
    response=client.get(base+'/api/v1/'+resource+'/',params={'q':"(filters:!((col:"+column+",opr:eq,value:'"+value+"')))"},timeout=20)
    response.raise_for_status();return response.json().get('result',[])



def read_export(client,base,dashboard_id):
    # Superset 3.1 omits UUID from dashboard list/detail. The read-only
    # export endpoint preserves the real UUIDs for all related artifacts.
    response=client.get(base+'/api/v1/dashboard/export/',params={'q':json.dumps([dashboard_id])},timeout=30)
    response.raise_for_status()
    result={'dashboards':[], 'datasets':[], 'charts':[]}
    with zipfile.ZipFile(io.BytesIO(response.content)) as z:
        if sum(item.file_size for item in z.infolist())>10*1024*1024:raise RuntimeError('Dashboard export exceeds verification bound')
        for name in z.namelist():
            for kind in result:
                if '/'+kind+'/' in '/'+name and name.endswith('.yaml'):
                    result[kind].append(yaml.safe_load(z.read(name)))
    return result


def sync_layout(client, base, value):
    """Replace this owned dashboard's layout; retain old chart objects for recovery.

    Superset 3.1 import appends old chart associations and layout components.
    Its dashboard update API reconciles associations from metadata.positions.
    IDs must come from the imported UUIDs, never from bundle-local chart numbers.
    """
    dashboards = find(client, base, 'dashboard', 'slug', SLUG)
    if len(dashboards) != 1:
        raise RuntimeError('KPI dashboard identity/readback mismatch')
    dashboard_id = dashboards[0]['id']
    exported = read_export(client, base, dashboard_id)
    if len(exported['dashboards']) != 1 or exported['dashboards'][0].get('uuid') != value['dashboard']['uuid']:
        raise RuntimeError('KPI dashboard UUID mismatch')
    imported = exported['dashboards'][0]['position']
    id_by_uuid = {node['meta']['uuid']: node['meta']['chartId'] for node in imported.values()
                  if isinstance(node, dict) and node.get('type') == 'CHART'}
    position = deepcopy(value['dashboard']['position'])
    ids = {}
    for node in position.values():
        if isinstance(node, dict) and node.get('type') == 'CHART':
            meta = node['meta']
            if meta['uuid'] not in id_by_uuid:
                raise RuntimeError('KPI chart missing before layout update')
            ids[meta['chartId']] = id_by_uuid[meta['uuid']]
            meta['chartId'] = id_by_uuid[meta['uuid']]
    response = client.get(base + '/api/v1/dashboard/' + str(dashboard_id), timeout=20)
    response.raise_for_status()
    current = json.loads(response.json()['result']['json_metadata'])
    current_filters = {f['id']: f for f in current.get('native_filter_configuration', [])}
    metadata = deepcopy(value['dashboard']['metadata'])
    dataset_ids = {}
    for native in metadata['native_filter_configuration']:
        # Import resolves dataset UUIDs to installation-specific dataset IDs.
        targets = current_filters.get(native['id'], {}).get('targets', [])
        if len(targets) != len(native['targets']) or any(not t.get('datasetId') for t in targets):
            raise RuntimeError('KPI native filter dataset mapping incomplete')
        for expected, target in zip(native['targets'], targets):
            if expected['column'] != target['column']:
                raise RuntimeError('KPI native filter column mapping mismatch')
            uid = expected['datasetUuid']
            if uid in dataset_ids and dataset_ids[uid] != target['datasetId']:
                raise RuntimeError('KPI native filter dataset identity mismatch')
            dataset_ids[uid] = target['datasetId']
        native['targets'] = targets
        native['scope']['excluded'] = [ids[i] for i in native['scope']['excluded']]
        native['chartsInScope'] = [ids[i] for i in native['chartsInScope']]
    for dataset in value['datasets']:
        sync_dataset_columns(client, base, dataset_ids[dataset['uuid']], dataset)
    metadata['positions'] = position
    response = client.put(base + '/api/v1/dashboard/' + str(dashboard_id), json={
        'dashboard_title': TITLE, 'css': value['dashboard']['css'],
        'json_metadata': json.dumps(metadata, ensure_ascii=False), 'published': True,
    }, timeout=30)
    response.raise_for_status()


def sync_dataset_columns(client, base, dataset_id, expected):
    """Refresh physical column metadata only when required; preserve other columns."""
    url = base + '/api/v1/dataset/' + str(dataset_id)
    response = client.get(url, timeout=20)
    response.raise_for_status()
    dataset = response.json()['result']
    if (dataset.get('table_name') != expected['table_name'] or dataset.get('schema') != 'gold'
            or dataset.get('database', {}).get('database_name') != 'KPI API Trino'):
        raise RuntimeError('KPI dataset mapping mismatch before metadata update')
    labels = {c['column_name']: c['verbose_name'] for c in expected['columns']}
    if not set(labels).issubset({c['column_name'] for c in dataset['columns']}):
        response = client.put(url + '/refresh', timeout=45)
        response.raise_for_status()
        response = client.get(url, timeout=20)
        response.raise_for_status()
        dataset = response.json()['result']
    if not set(labels).issubset({c['column_name'] for c in dataset['columns']}):
        raise RuntimeError('KPI physical columns missing after metadata refresh')
    columns = [dict(id=c['id'], column_name=c['column_name'],
                    verbose_name=labels.get(c['column_name'], c.get('verbose_name')))
               for c in dataset['columns']]
    response = client.put(url, json={'columns': columns}, timeout=30)
    response.raise_for_status()


def verify(client,base,value):
    dashboards=find(client,base,'dashboard','slug',SLUG)
    if len(dashboards)!=1:raise RuntimeError('KPI dashboard identity/readback mismatch')
    exported=read_export(client,base,dashboards[0]['id'])
    if len(exported['dashboards'])!=1 or exported['dashboards'][0].get('uuid')!=value['dashboard']['uuid']:
        raise RuntimeError('KPI dashboard UUID mismatch')
    expected={d['uuid']:d['table_name'] for d in value['datasets']}
    if {d.get('uuid'):d.get('table_name') for d in exported['datasets']}!=expected:
        raise RuntimeError('KPI dataset import incomplete')
    if {d.get('uuid') for d in exported['charts']}!={uid for chart,uid in value['charts']}:
        raise RuntimeError('KPI chart import incomplete')
    positions = exported['dashboards'][0].get('position', {})
    actual = {node['meta'].get('uuid') for node in positions.values()
              if isinstance(node,dict) and node.get('type')=='CHART'}
    if actual != {uid for chart,uid in value['charts']}:
        raise RuntimeError('KPI layout chart identity mismatch')
    return dashboards[0]['id']


def provision():
    from kpi_api_scope import require_api_scope,trino_rows
    if require_api_scope()['mode']!='api_main':raise RuntimeError('Live KPI dashboard provisioning requires application scope')
    for table in KPI_OUTPUTS:
        rows=trino_rows('SELECT count(*) FROM lakehouse.gold.'+table)
        if not rows or rows[0][0]<=0:raise RuntimeError('KPI Gold table empty/missing: '+table)
    latest=trino_rows("SELECT max_by(quy_danh_gia, cast(substr(quy_danh_gia,4) as integer)*4+cast(substr(quy_danh_gia,2,1) as integer)) FROM lakehouse.gold.kpi_chi_tiet_dashboard")[0][0]
    value=bundle(latest)
    path=package(value,Path('/opt/airflow/spark/.generated_exports/kpi-api-dashboard.zip'))
    client,base=session()
    try:
        existing=find(client,base,'dashboard','slug',SLUG)
        if existing:
            if len(existing)!=1:raise RuntimeError('Dashboard slug is owned by another artifact; refuse overwrite')
            owner_uuid=existing[0].get('uuid')
            if owner_uuid is None:
                exported=read_export(client,base,existing[0]['id'])
                owner_uuid=exported['dashboards'][0].get('uuid') if len(exported['dashboards'])==1 else None
            if owner_uuid!=value['dashboard']['uuid']:raise RuntimeError('Dashboard slug is owned by another artifact; refuse overwrite')
        with path.open('rb') as f:
            response=client.post(base+'/api/v1/dashboard/import/',files={'formData':(path.name,f,'application/zip')},data={'overwrite':'true'},timeout=90)
        response.raise_for_status()
        sync_layout(client,base,value)
        dashboard_id=verify(client,base,value)
        return dict(imported=True,dashboard_verified=True,dashboard_status='READY',dashboard_slug=SLUG,dashboard_id=dashboard_id,dashboard_action='UPSERT_VERIFIED')
    finally:
        client.close()
