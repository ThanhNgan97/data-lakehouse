import React, { useEffect, useRef, useState } from 'react';
import axios from 'axios';
import Icon from '../components/icons';
import { Badge, EmptyState } from '../components/ui';

const API_URL = import.meta.env.VITE_API_URL || 'http://localhost:8000/api';

const CatalogHistoryTimeline = ({ admin = false }) => {
  const [references, setReferences] = useState([]);
  const [selectedRef, setSelectedRef] = useState('main');
  const [commits, setCommits] = useState([]);
  const [loading, setLoading] = useState(false);
  const [error, setError] = useState('');

  const drawer = useRef(null);
  const [detail, setDetail] = useState(null);
  const [copyStatus, setCopyStatus] = useState('');
  const [revision, setRevision] = useState(0);
  const [referencesError, setReferencesError] = useState(false);

  const authHeader = { Authorization: `Bearer ${localStorage.getItem('token')}` };

  useEffect(() => {
    const controller = new AbortController();
    setReferencesError(false);
    axios.get(API_URL + '/catalog/references', { headers: authHeader, signal: controller.signal })
      .then(({ data }) => { if (!controller.signal.aborted) setReferences(data.references || []); })
      .catch(() => { if (!controller.signal.aborted) setReferencesError(true); });
    return () => controller.abort();
  }, [revision]);

  useEffect(() => {
    const controller = new AbortController();
    setLoading(true);
    setError('');
    axios.get(API_URL + '/catalog/history', {
      headers: authHeader, signal: controller.signal, params: { ref: selectedRef, limit: 50 },
    }).then(({ data }) => { if (!controller.signal.aborted) setCommits(data.commits || []); })
      .catch(() => { if (!controller.signal.aborted) setError('Không tải được lịch sử của ' + selectedRef + '.'); })
      .finally(() => { if (!controller.signal.aborted) setLoading(false); });
    return () => controller.abort();
  }, [selectedRef, revision]);

  const formatTime = (iso) => {
    if (!iso) return '—';
    return new Date(iso).toLocaleString('vi-VN');
  };

  if (admin) return (
    <section className="admin-page">
      <div className="admin-page-heading"><div><h1>Lịch sử Branch/Merge</h1><p>Xem tối đa 50 commit Nessie của tham chiếu đã chọn.</p></div></div>
      <div className="admin-panel" aria-busy={loading}>
        <div className="admin-toolbar">
          <label htmlFor="nessie-ref">Tham chiếu</label>
          <select className="admin-input" id="nessie-ref" value={selectedRef} onChange={(event) => { setLoading(true); setSelectedRef(event.target.value); }}>
            {!references.some(({ name }) => name === selectedRef) && <option value={selectedRef}>{selectedRef}</option>}
            {references.map(({ name, type }) => <option key={name} value={name}>{name} · {type}</option>)}
          </select>
          {(referencesError || error) && <button className="admin-button" type="button" onClick={() => setRevision((value) => value + 1)}>Thử lại</button>}
        </div>
        {referencesError && <p className="admin-state" role="alert">Không tải được danh sách tham chiếu.</p>}
        {loading ? <p role="status" className="admin-state">Đang tải lịch sử…</p> :
          error ? <p role="alert" className="admin-state">{error || 'Không tải được danh sách tham chiếu.'}</p> :
            !commits.length ? <p className="admin-state">Chưa có commit cho tham chiếu này.</p> :
              <div className="admin-grid-scroll" tabIndex={0} role="region" aria-label="Lịch sử commit">
                <table className="admin-grid">
                  <thead><tr>{['Thời gian', 'Commit', 'Thông điệp', 'Tác giả'].map((name) => <th key={name} scope="col">{name}</th>)}</tr></thead>
                  <tbody>{commits.map((commit, index) => <tr key={commit.hash || index}>
                    <td>{formatTime(commit.commit_time)}</td>
                    <td><button className="admin-button font-mono" type="button" onClick={() => {
                      setDetail(commit); setCopyStatus(''); drawer.current.showModal();
                    }}>{commit.hash?.slice(0, 10) || 'Xem commit'}</button></td>
                    <td><span className="admin-cell" title={commit.message}>{commit.message || '—'}</span></td>
                    <td>{commit.author || '—'}</td>
                  </tr>)}</tbody>
                </table>
              </div>}
      </div>
      <dialog ref={drawer} className="admin-drawer admin-right" aria-labelledby="commit-heading">
        <div className="admin-panel-header"><h2 id="commit-heading">Chi tiết commit</h2>
          <button type="button" className="admin-button" onClick={() => drawer.current.close()}>Đóng</button>
        </div>
        {detail && <div className="admin-form break-words">
          <strong>{detail.message || '—'}</strong>
          <p>{formatTime(detail.commit_time)} · {detail.author || '—'}</p>
          {detail.hash && <>
            <code className="break-all">{detail.hash}</code>
            <button className="admin-button" type="button" onClick={async () => {
              try {
                await navigator.clipboard.writeText(detail.hash);
                setCopyStatus('Đã sao chép hash.');
              } catch {
                setCopyStatus('Hãy chọn và sao chép hash ở phía trên.');
              }
            }}>Sao chép hash</button>
          </>}
          {copyStatus && <p role="status">{copyStatus}</p>}
        </div>}
      </dialog>
    </section>
  );

  return (
    <div className="h-full overflow-y-auto bg-canvas p-4 sm:p-5 lg:p-6">
      <div className="mx-auto w-full max-w-[1180px]">
        <div className="mb-6 flex flex-col gap-4 border-b border-line pb-5 sm:flex-row sm:items-end sm:justify-between">
          <div className="min-w-0">
            <p className="mb-1.5 font-data text-[10px] font-semibold uppercase tracking-[0.14em] text-cobalt-700">
              Git-for-data
            </p>
            <h3 className="font-display text-xl font-bold tracking-tight text-navy-950">
              Lịch sử Branch/Merge
            </h3>
            <p className="mt-1.5 max-w-2xl text-sm leading-6 text-ink-500">
              Lịch sử commit của reference đang được chọn trong Nessie catalog.
            </p>
          </div>

          <div className="relative w-full sm:w-auto">
            <Icon
              name="gitBranch"
              className="pointer-events-none absolute left-3 top-1/2 h-3.5 w-3.5 -translate-y-1/2 text-ink-400"
            />
            <select
              value={selectedRef}
              onChange={(e) => setSelectedRef(e.target.value)}
              className="h-9 w-full rounded-control border border-line bg-white pl-8 pr-8 font-data text-xs font-medium text-ink-700 shadow-sm outline-none transition hover:border-cobalt-200 focus:border-cobalt-400 focus:ring-2 focus:ring-cobalt-500/15 sm:min-w-[210px]"
            >
              {references.length === 0 && <option value="main">main</option>}
              {references.map((r) => (
                <option key={r.name} value={r.name}>
                  {r.type === 'TAG' ? '🏷 ' : '⑂ '}
                  {r.name}
                </option>
              ))}
            </select>
          </div>
        </div>

        {(error || referencesError) && (
          <div className="mb-5 flex items-start gap-2.5 rounded-panel border border-rose-200 bg-rose-50 px-4 py-3 text-sm text-rose-700 shadow-sm">
            <Icon name="alertTriangle" className="mt-0.5 h-4 w-4 shrink-0" />
            <span>{error}</span>
          </div>
        )}

        {loading ? (
          <div className="flex min-h-[180px] items-center justify-center">
            <div className="flex items-center gap-2.5 rounded-panel border border-line bg-white px-4 py-3 text-sm text-ink-500 shadow-card">
              <Icon name="refresh" className="h-4 w-4 animate-spin text-cobalt-600" />
              Đang tải lịch sử commit...
            </div>
          </div>
        ) : commits.length === 0 ? (
          <div className="overflow-hidden rounded-panel border border-line bg-white shadow-card">
            <EmptyState icon="gitBranch" title="Chưa có commit nào trên ref này" />
          </div>
        ) : (
          <ol className="relative ml-3 border-l border-cobalt-100 sm:ml-4">
            {commits.map((c, idx) => (
              <li key={c.hash || idx} className="relative mb-5 ml-6 last:mb-0 sm:ml-8">
                <span
                  className={`absolute -left-[31px] top-5 flex h-4 w-4 items-center justify-center rounded-full border-2 border-white ring-4 ring-canvas sm:-left-[39px] ${
                    idx === 0 ? 'bg-cobalt-600' : 'bg-ink-300'
                  }`}
                >
                  <span className="h-1.5 w-1.5 rounded-full bg-white" />
                </span>

                <article className="rounded-panel border border-line bg-white px-4 py-4 shadow-card transition hover:border-cobalt-200 sm:px-5">
                  <div className="flex flex-col gap-3 sm:flex-row sm:items-start sm:justify-between">
                    <p className="min-w-0 text-sm font-semibold leading-6 text-ink-900 sm:text-[15px]">
                      {c.message || '(không có message)'}
                    </p>

                    {idx === 0 && (
                      <div className="shrink-0">
                        <Badge tone="lake">Mới nhất</Badge>
                      </div>
                    )}
                  </div>

                  <div className="mt-3 flex flex-col gap-2 border-t border-ink-100 pt-3 text-xs text-ink-500 sm:flex-row sm:flex-wrap sm:items-center sm:gap-x-4 sm:gap-y-2">
                    <span className="inline-flex w-fit max-w-full items-center rounded-md border border-ink-100 bg-ink-50 px-2 py-1 font-data text-[11px] font-medium text-ink-600">
                      {c.hash ? c.hash.slice(0, 8) : '—'}
                    </span>

                    <span className="inline-flex min-w-0 items-center gap-1.5">
                      <Icon name="users" className="h-3.5 w-3.5 shrink-0 text-ink-400" />
                      <span className="truncate">{c.author || 'unknown'}</span>
                    </span>

                    <span className="inline-flex items-center gap-1.5 whitespace-nowrap">
                      <Icon name="clock" className="h-3.5 w-3.5 shrink-0 text-ink-400" />
                      <span className="font-data text-[11px]">{formatTime(c.commit_time)}</span>
                    </span>
                  </div>
                </article>
              </li>
            ))}
          </ol>
        )}
      </div>
    </div>
  );
};

export default CatalogHistoryTimeline;
