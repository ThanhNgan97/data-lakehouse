import { useEffect, useState } from 'react';
import axios from 'axios';
import { Link, useSearchParams } from 'react-router-dom';
import { apiModelBaseUrl, apiModelError, apiModelTimeout } from './adminApiModelClient';

const registryUrl = apiModelBaseUrl + '/admin/api-models';
const layers = { bronze: 'Bronze', silver: 'Silver', gold: 'Gold' };
const adminLink = (view, params = {}) => '/admin?' + new URLSearchParams({ view, ...params });
const byVersion = (a, b) => b.model_version.localeCompare(a.model_version, 'en', { numeric: true });

function useRegistry(path, revision) {
  const [result, setResult] = useState(null);
  useEffect(() => {
    if (path === null) return;
    const controller = new AbortController();
    axios.get(registryUrl + path, {
      timeout: apiModelTimeout,
      headers: { Authorization: 'Bearer ' + localStorage.getItem('token') },
      signal: controller.signal,
    }).then(({ data }) => {
      if (!controller.signal.aborted) setResult(
        (path === '' ? Array.isArray(data) : typeof data?.yaml === 'string')
          ? { path, revision, data }
          : { path, revision, error: 'Backend không trả registry hợp lệ. Kiểm tra cấu hình proxy /api.' },
      );
    }).catch((error) => {
      if (!controller.signal.aborted) setResult({
        path, revision, error: apiModelError(error, 'Không tải được danh mục mô hình API.'),
      });
    });
    return () => controller.abort();
  }, [path, revision]);
  return path !== null && result?.path === path && result.revision === revision ? result : null;
}

function Table({ label, columns, children }) {
  return (
    <div className="admin-grid-scroll" role="region" aria-label={label} tabIndex={0}>
      <table className="admin-grid">
        <thead><tr>{columns.map((column) => <th scope="col" key={column}>{column}</th>)}</tr></thead>
        <tbody>{children}</tbody>
      </table>
    </div>
  );
}

function SourceList({ sources }) {
  if (!sources.length) return <p className="admin-state">Chưa có nguồn nào của tài khoản gắn với dataset này.</p>;
  return <Table label="Nguồn sử dụng" columns={['Nguồn API', 'Phiên bản đang gắn']}>
    {sources.map((source) => (
      <tr key={source.id}>
        <td><Link className="admin-button" to={adminLink('api-sources', { source: source.id })}>{source.name}</Link></td>
        <td>{source.model_version || 'Chưa ghim phiên bản'}</td>
      </tr>
    ))}
  </Table>;
}

export default function AdminApiModels() {
  const [params] = useSearchParams();
  const dataset = params.get('dataset');
  const version = params.get('version');
  const tab = params.get('tab') || 'versions';
  const [query, setQuery] = useState('');
  const [layer, setLayer] = useState('');
  const [usage, setUsage] = useState('');
  const [revision, setRevision] = useState(0);
  const registry = useRegistry('', revision);
  const entry = registry?.data?.find((item) => item.dataset_id === dataset);
  const versions = [...(entry?.versions || [])].sort(byVersion);
  const selected = version || versions[0]?.model_version;
  const details = useRegistry(dataset && selected && tab === 'configuration'
    ? '/' + encodeURIComponent(dataset) + '/versions/' + encodeURIComponent(selected)
    : null, revision);
  const filtered = (registry?.data || []).filter((item) =>
    item.dataset_id.toLowerCase().includes(query.trim().toLowerCase()) &&
    (!layer || item.versions.some((itemVersion) => itemVersion.layer === layer)) &&
    (!usage || Boolean(item.sources.length) === (usage === 'used'))
  );
  const detailLink = (itemVersion, nextTab = tab) => adminLink('api-models', {
    dataset, version: itemVersion, tab: nextTab,
  });

  return (
    <section className="admin-page">
      <div className="admin-page-heading">
        <div>
          {dataset && <Link className="admin-button mb-2" to={adminLink('api-models')}>Về danh mục mô hình</Link>}
          <h1>{dataset || 'Mô hình API'}</h1>
          <p>{dataset ? 'Phiên bản và nguồn sử dụng của mô hình.' : 'Tra cứu mô hình API đã đăng ký và phiên bản gắn với từng nguồn của tài khoản.'}</p>
        </div>
        <div className="flex flex-wrap gap-2"><button className="admin-button" type="button" onClick={() => setRevision((current) => current + 1)}>Làm mới</button><Link className="admin-button admin-primary" to={adminLink('api-model-builder')}>Đăng ký mô hình</Link></div>
      </div>
      <div className="admin-panel" aria-busy={!registry || (tab === 'configuration' && Boolean(entry && selected) && !details)}>
        {!registry ? <p className="admin-state" role="status">Đang tải danh mục mô hình…</p> :
          registry.error ? <p className="admin-state" role="alert">{registry.error}</p> :
            !dataset ? <>
              <div className="admin-toolbar">
                <input className="admin-input" aria-label="Tìm mô hình" placeholder="Tìm theo dataset…" value={query} onChange={(event) => setQuery(event.target.value)} />
                <select className="admin-input" aria-label="Lọc theo tầng" value={layer} onChange={(event) => setLayer(event.target.value)}>
                  <option value="">Mọi tầng</option>
                  {Object.entries(layers).map(([id, label]) => <option key={id} value={id}>{label}</option>)}
                </select>
                <select className="admin-input" aria-label="Lọc theo sử dụng" value={usage} onChange={(event) => setUsage(event.target.value)}>
                  <option value="">Mọi trạng thái sử dụng</option><option value="used">Có nguồn đang dùng</option><option value="unused">Chưa có nguồn đang dùng</option>
                </select>
              </div>
              {filtered.length ? <Table label="Danh mục mô hình" columns={['Dataset', 'Phiên bản đang dùng', 'Mới nhất', 'Tầng đã cấu hình']}>
                {filtered.map((item) => {
                  const latest = [...item.versions].sort(byVersion)[0];
                  const used = [...new Set(item.sources.map((source) => source.model_version || 'Chưa ghim phiên bản'))];
                  return <tr key={item.dataset_id}>
                    <td><Link className="admin-button" to={adminLink('api-models', { dataset: item.dataset_id, version: latest.model_version })}>{item.dataset_id}</Link></td>
                    <td>{used.length ? used.join(', ') : 'Chưa sử dụng'}</td>
                    <td>{latest.model_version}</td>
                    <td>{[...new Set(item.versions.map((itemVersion) => layers[itemVersion.layer]))].join(', ')}</td>
                  </tr>;
                })}
              </Table> : <p className="admin-state">{registry.data.length ? 'Không có mô hình khớp bộ lọc.' : 'Chưa có mô hình API trong registry.'}</p>}
            </> : !entry || !versions.some((item) => item.model_version === selected) ?
              <p className="admin-state" role="alert">Không tìm thấy mô hình hoặc phiên bản trong registry.</p> : <>
                <div className="admin-toolbar">
                  <label htmlFor="admin-model-version">Phiên bản</label>
                  <select id="admin-model-version" className="admin-input" value={selected} onChange={(event) =>
                    setParams({ view: 'api-models', dataset, version: event.target.value, tab })
                  }>
                    {versions.map((item) => <option key={item.model_version}>{item.model_version}</option>)}
                  </select>
                  {[['versions', 'Phiên bản'], ['sources', 'Nguồn sử dụng'], ['configuration', 'Cấu hình kỹ thuật']].map(([id, label]) => (
                    <Link key={id} className="admin-button" aria-current={tab === id ? 'page' : undefined} to={detailLink(selected, id)}>{label}</Link>
                  ))}
                </div>
                {tab === 'sources' ? <SourceList sources={entry.sources} /> :
                  tab === 'configuration' ? !details ? <p className="admin-state" role="status">Đang tải cấu hình…</p> :
                    details.error ? <p className="admin-state" role="alert">{details.error}</p> : <>
                      <details open><summary className="admin-toolbar">YAML</summary><pre className="admin-model-config" tabIndex={0}>{details.data.yaml}</pre></details>
                      <details><summary className="admin-toolbar">JSON Schema</summary><pre className="admin-model-config" tabIndex={0}>{JSON.stringify(details.data.json_schema, null, 2)}</pre></details>
                    </> :
                    <Table label="Phiên bản mô hình" columns={['Phiên bản', 'Schema', 'Tầng đã cấu hình', 'Nguồn đang gắn']}>
                      {versions.map((item) => <tr key={item.model_version}>
                        <td><Link className="admin-button" to={detailLink(item.model_version, 'configuration')}>{item.model_version}</Link></td>
                        <td>{item.schema_version}</td><td>{layers[item.layer]}</td>
                        <td>{entry.sources.filter((source) => source.model_version === item.model_version).length}</td>
                      </tr>)}
                    </Table>}
              </>}
      </div>
    </section>
  );
}
