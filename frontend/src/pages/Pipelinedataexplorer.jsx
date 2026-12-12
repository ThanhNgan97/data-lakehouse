import React, { useEffect, useState } from 'react';
import axios from 'axios';
import { PanelLeftClose, PanelLeftOpen, RefreshCw } from 'lucide-react';

const API_URL = import.meta.env.VITE_API_URL || 'http://localhost:8000/api';
const layers = [
  { id: 'bronze', label: 'Bronze', color: '#a35b36' },
  { id: 'silver', label: 'Silver', color: '#64748b' },
  { id: 'gold', label: 'Gold', color: '#a36a13' },
];
const previewLimit = 50;
const silverPreview = 'kpi_cusc_master';

const exportCSV = (columns, rows, filename = 'export.csv') => {
  const header = columns.join(',');
  const body = rows.map((r) =>
    columns.map((c) => `"${String(r[c] ?? '').replace(/"/g, '""')}"`).join(',')
  ).join('\n');
  const blob = new Blob([`\uFEFF${header}\n${body}`], { type: 'text/csv;charset=utf-8;' });
  const url = URL.createObjectURL(blob);
  const a = document.createElement('a'); a.href = url; a.download = filename; a.click();
  URL.revokeObjectURL(url);
};

function usePipelineData(path, revision) {
  const [result, setResult] = useState(null);
  useEffect(() => {
    if (!path) return;
    const controller = new AbortController();
    axios.get(API_URL + '/pipeline/' + path, {
      signal: controller.signal,
      headers: { Authorization: 'Bearer ' + localStorage.getItem('token') },
    }).then(({ data }) => {
      if (!controller.signal.aborted) setResult({ path, revision, data });
    }).catch((error) => {
      if (!controller.signal.aborted) setResult({ path, revision, error: error.response?.status || true });
    });
    return () => controller.abort();
  }, [path, revision]);
  return path && result?.path === path && result.revision === revision ? result : null;
}

const cellText = (value) => {
  if (value === null || value === undefined) return 'NULL';
  if (value === '') return '""';
  return typeof value === 'object' ? JSON.stringify(value) : String(value);
};

export default function PipelineDataExplorer() {
  const [layer, setLayer] = useState('bronze');
  const [selection, setSelection] = useState('');
  const [inventoryQuery, setInventoryQuery] = useState('');
  const [previewQuery, setPreviewQuery] = useState('');
  const [collapsed, setCollapsed] = useState(false);
  const [catalogRevision, setCatalogRevision] = useState(0);
  const [previewRevision, setPreviewRevision] = useState(0);
  const [unit, setUnit] = useState(null);
  const catalog = usePipelineData(layer === 'bronze' ? null : 'catalog/tables', catalogRevision);
  const entries = layer === 'bronze' ? ['Tệp mới nhất'] : catalog?.data?.[layer] || [];
  const visibleEntries = entries.filter((entry) => entry.toLowerCase().includes(inventoryQuery.trim().toLowerCase()));
  const params = new URLSearchParams({ limit: previewLimit });
  if (layer === 'gold' && selection) params.set('table', selection);
  if (unit) params.set('nhom_don_vi', unit.code);
  const previewPath = selection ? layer + '/preview?' + params : null;
  const preview = usePipelineData(previewPath, previewRevision);
  const data = preview?.data;
  const rows = (data?.rows || []).filter((row) => Object.values(row).some(
    (value) => cellText(value).toLowerCase().includes(previewQuery.trim().toLowerCase())
  ));
  const name = data?.source_file || data?.source_table || selection;
  const layerLabel = layers.find(({ id }) => id === layer).label;

  function selectDataset(entry) {
    setSelection(entry);
    setPreviewQuery('');
    setPreviewRevision((previous) => previous + 1);
    setUnit(null);
  }

  return (
    <section className="admin-page">
      <div className="admin-page-heading">
        <div><h1>Dữ liệu Pipeline</h1><p>Khám phá dữ liệu theo từng tầng Lakehouse.</p></div>
      </div>
      <div className="admin-layer-tabs" role="group" aria-label="Tầng dữ liệu">
        {layers.map(({ id, label, color }) => (
          <button key={id} type="button" aria-pressed={layer === id} style={{ '--layer-color': color }}
            onClick={() => {
              if (layer === id) return;
              setLayer(id);
              setCatalogRevision((previous) => previous + 1);
              setInventoryQuery('');
              selectDataset('');
            }}>
            <i aria-hidden="true" />{label}
          </button>
        ))}
      </div>
      <div className="admin-explorer" data-collapsed={collapsed}>
        <aside className="admin-panel admin-inventory" aria-label="Danh mục dữ liệu">
          <div className="admin-panel-header">
            {!collapsed && <h2>Danh mục dữ liệu</h2>}
            <button type="button" className="admin-icon-button" aria-expanded={!collapsed}
              aria-label={collapsed ? 'Mở rộng danh mục' : 'Thu gọn danh mục'}
              title={collapsed ? 'Mở rộng danh mục' : 'Thu gọn danh mục'}
              onClick={() => setCollapsed(!collapsed)}>
              {collapsed ? <PanelLeftOpen size={17} /> : <PanelLeftClose size={17} />}
            </button>
          </div>
          {!collapsed && <>
            {layer === 'silver' && <p className="px-4 pt-3 text-ink-500">Xem trước khả dụng cho {silverPreview}.</p>}
            {layer !== 'bronze' && entries.length > 0 && <div className="admin-toolbar">
              <input className="admin-input w-full" aria-label="Tìm bảng trong danh mục" placeholder="Tìm bảng…" value={inventoryQuery}
                onChange={(event) => setInventoryQuery(event.target.value)} />
            </div>}
            {layer !== 'bronze' && !catalog ? <p className="admin-state" role="status">Đang tải danh mục…</p> :
              catalog?.error ? <div className="admin-state" role="alert">Không tải được danh mục. <button className="admin-button" onClick={() => setCatalogRevision((previous) => previous + 1)}>Thử lại</button></div> :
                visibleEntries.length === 0 ? <p className="admin-state">{entries.length ? 'Không tìm thấy bảng phù hợp.' : 'Danh mục chưa trả về bảng nào.'}</p> :
                  <ul>{visibleEntries.map((entry) => (
                    <li key={entry}>
                      {layer === 'silver' && entry !== silverPreview ?
                        <span className="block break-all px-2 py-2 text-ink-500">{entry}</span> :
                        <button type="button" aria-pressed={entry === selection} onClick={() => selectDataset(entry)}>{entry}</button>}
                    </li>
                  ))}</ul>}
          </>}
        </aside>
        <div className="admin-panel" aria-busy={Boolean(selection && !preview)}>
          <div className="admin-panel-header">
            <div className="min-w-0"><p className="text-ink-500">{layerLabel} / Xem trước</p><h2>{name || 'Chọn dữ liệu'}</h2></div>
            {selection && <button type="button" className="admin-button" onClick={() => setPreviewRevision((previous) => previous + 1)}>
              <RefreshCw size={15} />Tải lại
            </button>}
          </div>
          {!selection && <p className="admin-state">Chọn một mục trong danh mục để xem dữ liệu mẫu.</p>}
          {selection && !preview && <p role="status" className="admin-state">Đang tải dữ liệu mẫu…</p>}
          {preview?.error === 404 && layer === 'bronze' ? <p className="admin-state">Chưa có tệp ở Bronze hoặc Archive.</p> :
            preview?.error && <p role="alert" className="admin-state">Không tải được dữ liệu mẫu. Bấm Tải lại để thử lại.</p>}
          {data && <>
            <div className="admin-toolbar">
              {data.rows?.length > 0 && <input className="admin-input" aria-label="Tìm trong mẫu" placeholder="Tìm trong mẫu…" value={previewQuery}
                onChange={(event) => setPreviewQuery(event.target.value)} />}
              <span className="text-ink-500">Mẫu {data.rows?.length || 0} dòng{Number.isFinite(data.total_rows) && ' · Tổng ' + data.total_rows.toLocaleString('vi-VN') + ' dòng'}</span>
              {rows.length > 0 && <button type="button" className="admin-button"
                onClick={() => exportCSV(data.columns, rows, layer + '_preview.csv')}>Xuất mẫu CSV</button>}
              {unit && <button type="button" className="admin-button" onClick={() => { setUnit(null); setPreviewRevision((previous) => previous + 1); }}>Bỏ lọc {unit.label}</button>}
            </div>
            {rows.length ? <div className="admin-grid-scroll" role="region" aria-label="Bảng dữ liệu mẫu" tabIndex={0}>
              <table className="admin-grid">
                <thead><tr>{data.columns.map((column) => <th scope="col" key={column}>{column}</th>)}
                  {selection === 'kpi_tong_hop_don_vi' && entries.includes('kpi_chi_tiet_dashboard') && <th scope="col">Chi tiết</th>}
                </tr></thead>
                <tbody>{rows.map((row, index) => (
                  <tr key={index}>{data.columns.map((column) => {
                    const value = cellText(row[column]);
                    return <td key={column}><span className="admin-cell" title={value} tabIndex={value.length > 45 ? 0 : undefined}>{value}</span></td>;
                  })}
                  {selection === 'kpi_tong_hop_don_vi' && entries.includes('kpi_chi_tiet_dashboard') &&
                    <td>{row.nhom_don_vi && <button type="button" className="admin-button" onClick={() => {
                      selectDataset('kpi_chi_tiet_dashboard');
                      setUnit({ code: row.nhom_don_vi, label: row.ten_phong_ban || row.nhom_don_vi });
                    }}>Xem đơn vị</button>}</td>}
                  </tr>
                ))}</tbody>
              </table>
            </div> : <p className="admin-state">{data.rows?.length ? 'Không có dòng nào khớp trong mẫu.' : 'Không có bản ghi để xem trước.'}</p>}
          </>}
        </div>
      </div>
    </section>
  );
}
