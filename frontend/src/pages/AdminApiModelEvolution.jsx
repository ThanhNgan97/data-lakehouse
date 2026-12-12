import { useEffect, useState } from 'react';
import axios from 'axios';
import { Link, useNavigate, useSearchParams } from 'react-router-dom';

const api = import.meta.env.VITE_API_URL || 'http://localhost:8000/api';
const textFor = { same: 'Khớp kiểu quan sát', added: 'Trường mới', missing: 'Chưa thấy trong mẫu',
  type: 'Khác kiểu', uncertain: 'Chỉ thấy null', unobserved: 'Chưa có mẫu' };

export default function AdminApiModelEvolution() {
  const [params] = useSearchParams();
  const navigate = useNavigate();
  const sourceId = params.get('source');
  const [source, setSource] = useState(null);
  const [result, setResult] = useState(null);
  const [path, setPath] = useState(null);
  const [filter, setFilter] = useState('changed');
  const [version, setVersion] = useState('');
  const [busy, setBusy] = useState(true);
  const [error, setError] = useState('');
  const request = (method, endpoint, data, signal) => axios({
    method, url: api + endpoint, data, signal,
    headers: { Authorization: 'Bearer ' + localStorage.getItem('token') },
  });

  function showError(failure) {
    const detail = failure.response?.data?.detail;
    setError(typeof detail === 'string' ? detail : 'Không thể thực hiện yêu cầu. Kiểm tra giá trị đã nhập.');
  }

  useEffect(() => {
    const controller = new AbortController();
    request('get', '/api-sources', undefined, controller.signal).then(({ data }) => {
      const selected = data.find((item) => String(item.id) === sourceId);
      if (!selected?.model_version) setError('Nguồn chưa gắn phiên bản model trong tài khoản này.');
      else {
        setSource(selected);
        setPath(selected.metadata_info?.records_path || null);
      }
    }).catch((failure) => { if (!controller.signal.aborted) showError(failure); })
      .finally(() => { if (!controller.signal.aborted) setBusy(false); });
    return () => controller.abort();
  }, [sourceId]);

  async function run(action) {
    if (busy || !source) return;
    setBusy(true);
    setError('');
    try { await action(); } catch (failure) { showError(failure); } finally { setBusy(false); }
  }

  function compare() {
    setResult(null);
    run(async () => {
      const { data } = await request('post', '/admin/api-models/sources/' + source.id + '/schema-diff', {
        source_id: source.id, records_path: path, pagination_mode: source.metadata_info?.pagination_mode || 'none',
      });
      setResult(data);
      setPath(data.sample.records_path);
    });
  }

  function create(event) {
    event.preventDefault();
    run(async () => {
      const { data } = await request('post', '/admin/api-models/sources/' + source.id + '/evolution-draft', {
        expected_dataset: result.dataset, expected_version: result.version, proposed_version: version,
      });
      navigate('/admin?' + new URLSearchParams({ view: 'api-model-builder', draft: data.id }));
    });
  }

  const rows = (result?.fields || []).filter(({ difference }) => filter === 'all' ||
    (filter === 'changed' ? difference !== 'same' : difference === filter));

  return <section className="admin-page">
    <div className="admin-page-heading"><div>
      <Link className="admin-button mb-2" to={'/admin?' + new URLSearchParams({ view: 'api-sources', source: sourceId || '' })}>Về nguồn API</Link>
      <h1>Kiểm tra schema mới</h1>
      {source && <p>{source.name} · {source.dataset_id}@{source.model_version}</p>}
    </div></div>
    {error && <p className="admin-state" role="alert">{error}</p>}
    {busy && <p className="admin-state" role="status">Đang tải hoặc kiểm tra nguồn…</p>}
    {source && <div className="admin-panel" aria-busy={busy}>
      <div className="admin-toolbar">
        {result?.sample.paths.length > 1 && <label>Đường dẫn bản ghi <select className="admin-input" value={path ?? '__choose'}
          onChange={(event) => setPath(event.target.value === '__choose' ? null : event.target.value)} disabled={busy}>
          <option value="__choose">Chọn mảng</option>
          {result.sample.paths.map((item) => <option value={item} key={item}>{item || 'Mảng gốc'}</option>)}
        </select></label>}
        <button className="admin-button admin-primary" disabled={busy} onClick={compare}>Lấy mẫu và so sánh</button>
        {result?.sample.row_count > 0 && <label>Khác biệt <select className="admin-input" value={filter} onChange={(event) => setFilter(event.target.value)}>
          <option value="changed">Chỉ thay đổi</option><option value="all">Tất cả</option>
          <option value="added">Trường mới</option><option value="missing">Chưa thấy</option><option value="type">Đổi kiểu</option>
        </select></label>}
      </div>
      {result && (result.sample.records_path !== path || !result.sample.row_count ?
        <p className="admin-state">Cần lấy mẫu ở đường dẫn đã chọn để so sánh.</p> : <>
          <p className="admin-toolbar">So sánh {result.sample.row_count} dòng mẫu. Trường chưa thấy có thể vẫn tồn tại ở trang khác.</p>
          {rows.length ? <div className="admin-grid-scroll" role="region" aria-label="Khác biệt schema" tabIndex={0}>
            <table className="admin-grid"><thead><tr>{['Trường', 'Kiểu đang dùng', 'Quan sát mới', 'Khác biệt'].map((item) => <th scope="col" key={item}>{item}</th>)}</tr></thead>
              <tbody>{rows.map((item) => <tr key={item.field}><td>{item.field}</td><td>{item.current || '—'}</td>
                <td>{item.observed || '—'}</td><td>{textFor[item.difference]}</td></tr>)}</tbody>
            </table>
          </div> : <p className="admin-state">Không có khác biệt khớp bộ lọc.</p>}
          <form className="admin-toolbar" onSubmit={create}>
            <label>Phiên bản đề xuất <input className="admin-input" value={version} required pattern="[0-9]+[.][0-9]+[.][0-9]+"
              onChange={(event) => setVersion(event.target.value)} placeholder="1.1.0" /></label>
            <button type="submit" className="admin-button" disabled={busy}>Tạo bản nháp từ phiên bản hiện tại</button>
          </form>
        </>)}
    </div>}
  </section>;
}
