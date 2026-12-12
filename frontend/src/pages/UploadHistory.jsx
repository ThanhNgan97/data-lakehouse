import React, { useEffect, useState } from 'react';
import axios from 'axios';
import Icon from '../components/icons';
import { Badge, Card, EmptyState } from '../components/ui';

const getStatusTone = (status) => {
  const normalized = String(status || '').toLowerCase();

  if (['success', 'completed', 'complete', 'uploaded', 'done'].includes(normalized)) {
    return 'success';
  }

  if (['running', 'in_progress', 'in-progress', 'processing', 'triggered', 'queued'].includes(normalized)) {
    return 'lake';
  }

  if (['warning', 'warn', 'trigger_failed'].includes(normalized)) {
    return 'warn';
  }

  if (['failed', 'error', 'upload_failed'].includes(normalized)) {
    return 'danger';
  }

  return 'ink';
};

const UploadHistory = () => {
  const [history, setHistory] = useState([]);
  const [loading, setLoading] = useState(true);
  const [error, setError] = useState(null);

  const [query, setQuery] = useState('');
  const [status, setStatus] = useState('');
  const [date, setDate] = useState('');
  const statuses = [...new Set(history.map((item) => item.status).filter(Boolean))];
  const visible = history.filter((item) => (
    (item.filename || '').toLowerCase().includes(query.trim().toLowerCase()) &&
    (!status || item.status === status) &&
    (!date || (item.uploaded_at && new Date(item.uploaded_at).toLocaleDateString('sv-SE') === date))
  ));
  const API_URL = import.meta.env.VITE_API_URL || 'http://localhost:8000/api';

  const fetchHistory = async () => {
    try {
      setLoading(true);
      const token = localStorage.getItem('token');
      const res = await axios.get(`${API_URL}/upload/history`, {
        headers: { Authorization: `Bearer ${token}` }
      });
      setHistory(res.data);
      setError(null);
    } catch (err) {
      console.error(err);
      setError('Lỗi khi tải lịch sử upload. Vui lòng thử lại.');
    } finally {
      setLoading(false);
    }
  };

  useEffect(() => {
    fetchHistory();
  }, []);

  if (loading) {
    return (
      <div className="flex h-full items-center justify-center bg-canvas p-6">
        <div className="flex items-center gap-2.5 rounded-panel border border-line bg-white px-4 py-3 text-sm text-ink-500 shadow-card">
          <Icon name="refresh" className="h-4 w-4 animate-spin text-cobalt-600" />
          Đang tải lịch sử...
        </div>
      </div>
    );
  }
  if (error) {
    return (
      <div className="flex h-full items-center justify-center bg-canvas p-6">
        <div className="flex max-w-lg items-center gap-3 rounded-panel border border-rose-200 bg-rose-50 px-4 py-3 text-sm text-rose-700 shadow-card">
          <Icon name="alertTriangle" className="h-4 w-4 shrink-0" />
          <span role="alert">{error} <button type="button" className="admin-button" onClick={fetchHistory}>Thử lại</button></span>
        </div>
      </div>
    );
  }

  return (
    <div className="admin-page">
      <div>
        <div className="admin-page-heading">
          <div><h1>Lịch sử tải lên</h1><p>Các tệp tải lên gần đây của tài khoản đang đăng nhập.</p></div>
          <button type="button" className="admin-button" onClick={fetchHistory}>
            <Icon name="refresh" className="h-4 w-4" />Tải lại
          </button>
        </div>

        {history.length === 0 ? (
          <Card className="overflow-hidden">
            <EmptyState icon="inbox" title="Chưa có dữ liệu tải lên nào" />
          </Card>
        ) : (
          <Card className="overflow-hidden">
            <div className="admin-toolbar">
              <input className="admin-input" aria-label="Tìm theo tên tệp" placeholder="Tìm tên tệp…" value={query} onChange={(e) => setQuery(e.target.value)} />
              <select className="admin-input" aria-label="Lọc theo trạng thái" value={status} onChange={(e) => setStatus(e.target.value)}>
                <option value="">Mọi trạng thái</option>
                {statuses.map((item) => <option key={item} value={item}>{item}</option>)}
              </select>
              <input className="admin-input" type="date" aria-label="Ngày tải lên" value={date} onChange={(e) => setDate(e.target.value)} />
            </div>
            {!visible.length && <p className="admin-state">Không có tệp khớp bộ lọc trong lịch sử đã tải.</p>}
            <div className="admin-grid-scroll" role="region" aria-label="Danh sách tệp tải lên" tabIndex={0}>
              <table className="admin-grid min-w-[840px] table-fixed">
                <thead className="border-b border-line bg-ink-50/80 font-data text-[10px] uppercase tracking-[0.08em] text-ink-500">
                  <tr>
                    <th className="w-[108px] px-4 py-3 font-semibold">ID người dùng</th>
                    <th className="w-[170px] px-4 py-3 font-semibold">Người upload</th>
                    <th className="px-4 py-3 font-semibold">Tên file</th>
                    <th className="w-[96px] px-4 py-3 font-semibold">Loại</th>
                    <th className="w-[112px] px-4 py-3 font-semibold">Kích thước</th>
                    <th className="w-[190px] px-4 py-3 font-semibold">Thời gian</th>
                    <th className="w-[138px] px-4 py-3 font-semibold">Trạng thái</th>
                  </tr>
                </thead>

                <tbody className="divide-y divide-ink-100 bg-white">
                  {visible.map((item) => (
                    <tr key={item.id} className="transition-colors hover:bg-cobalt-50/35">
                      <td className="whitespace-nowrap px-4 py-4 font-data text-xs text-ink-500">
                        {item.user_id}
                      </td>

                      <td className="px-4 py-4 font-medium text-ink-700">
                        <div className="truncate" title={item.full_name || 'N/A'}>
                          {item.full_name || 'N/A'}
                        </div>
                      </td>

                      <td className="px-4 py-4 text-ink-700" title={item.filename}>
                        <div className="flex min-w-0 items-center gap-2.5">
                          <span className="flex h-8 w-8 shrink-0 items-center justify-center rounded-lg border border-cobalt-100 bg-cobalt-50 text-cobalt-600">
                            <Icon name="file" className="h-3.5 w-3.5" />
                          </span>
                          <span className="min-w-0 truncate font-medium">
                            {item.filename}
                          </span>
                        </div>
                      </td>

                      <td className="whitespace-nowrap px-4 py-4 font-data text-xs text-ink-500">
                        {item.file_type?.split('/')[1] || item.file_type || 'N/A'}
                      </td>

                      <td className="whitespace-nowrap px-4 py-4 font-data text-xs text-ink-500">
                        {Number.isFinite(item.file_size_bytes) ? (item.file_size_bytes / 1024).toFixed(2) + ' KB' : '—'}
                      </td>

                      <td className="whitespace-nowrap px-4 py-4 font-data text-xs text-ink-500">
                        {new Date(item.uploaded_at).toLocaleString('vi-VN')}
                      </td>

                      <td className="whitespace-nowrap px-4 py-4">
                        <Badge tone={getStatusTone(item.status)}>
                          {item.status || 'Chưa rõ'}
                        </Badge>
                      </td>
                    </tr>
                  ))}
                </tbody>
              </table>
            </div>
          </Card>
        )}
      </div>
    </div>
  );
};

export default UploadHistory;
