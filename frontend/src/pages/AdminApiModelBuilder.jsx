import { useEffect, useRef, useState } from 'react';
import axios from 'axios';
import { Link, useSearchParams } from 'react-router-dom';
import { apiModelBaseUrl, apiModelError, apiModelTimeout } from './adminApiModelClient';
import { Braces, Cable, Table2, Play, Plus } from 'lucide-react';

const modelsUrl = '/admin?view=api-models';
const builderUrl = '/admin?view=api-model-builder';
const draftApi = '/admin/api-models';
const request = (method, path, data, signal) => axios({
  method, url: apiModelBaseUrl + path, data, signal,
  timeout: path.endsWith('/release') ? 95000 : apiModelTimeout,
  headers: { Authorization: 'Bearer ' + localStorage.getItem('token') },
});
const types = ['string', 'integer', 'long', 'double', 'boolean', 'timestamp'];
const defaultConfig = {
  source_id: null, records_path: null, pagination_mode: 'none', fields: [],
  layer: 'silver', record_id_field: '', updated_at_field: '', business_key: '',
  gold_template_version: null,
};
const emptyDraft = { dataset_id: '', base_version: null, proposed_version: '', configuration: defaultConfig };

function messageFor(error) {
  return apiModelError(error, 'Yêu cầu chưa hoàn tất. Vui lòng thử lại.');
}

const initialConnection = { url: '', auth_type: 'none', token: '', login_url: '', username: '', password: '',
  username_field: 'username', password_field: 'password', token_field: 'access_token', request_format: 'json' };

function ConnectionInputs({ value, onChange }) {
  const input = (key, title, type = 'text') => <label>{title}
    <input className="admin-input" type={type} value={value[key]} autoComplete="off"
      onChange={event => onChange({ ...value, [key]: event.target.value })} />
  </label>;
  return <>
    {input('url', 'URL API · GET', 'url')}
    <label>Xác thực<select className="admin-input" value={value.auth_type}
      onChange={event => onChange({ ...initialConnection, url: value.url, auth_type: event.target.value })}>
      <option value="none">Không xác thực</option><option value="bearer">Bearer token</option><option value="login">Đăng nhập lấy token</option>
    </select></label>
    {value.auth_type === 'bearer' && input('token', 'Bearer token', 'password')}
    {value.auth_type === 'login' && <>
      {input('login_url', 'URL đăng nhập', 'url')}
      {input('username', 'Tài khoản')}
      {input('password', 'Mật khẩu', 'password')}
      <details><summary>Định dạng đăng nhập</summary>
        {input('username_field', 'Trường tài khoản')}
        {input('password_field', 'Trường mật khẩu')}
        {input('token_field', 'Đường dẫn token')}
        <label>Định dạng<select className="admin-input" value={value.request_format}
          onChange={event => onChange({ ...value, request_format: event.target.value })}>
          <option value="json">JSON</option><option value="form">Form</option>
        </select></label>
      </details>
    </>}
  </>;
}

export default function AdminApiModelBuilder() {
  const [params, setParams] = useSearchParams();
  const draftId = params.get('draft');
  const [drafts, setDrafts] = useState([]);
  const [sources, setSources] = useState([]);
  const [draft, setDraft] = useState(emptyDraft);
  const [revision, setRevision] = useState(null);
  const [connection, setConnection] = useState(initialConnection);
  const [newField, setNewField] = useState('');
  const createdDraft = useRef(null);
  const [sample, setSample] = useState(null);
  const [preview, setPreview] = useState(null);
  const [dirty, setDirty] = useState(false);
  const [loading, setLoading] = useState(true);
  const [loadError, setLoadError] = useState('');
  const [reload, setReload] = useState(0);
  const [error, setError] = useState('');
  const [notice, setNotice] = useState('');
  const [pending, setPending] = useState('');
  const [review, setReview] = useState(null);
  const operation = useRef(false);
  const fieldDetails = useRef(null);
  const [detailName, setDetailName] = useState('');
  const [fieldQuery, setFieldQuery] = useState('');
  const [unconfirmedOnly, setUnconfirmedOnly] = useState(false);
  const config = draft.configuration;
  const visibleFields = config.fields.filter((field) => field.source.toLowerCase().includes(fieldQuery.trim().toLowerCase()) &&
    (!unconfirmedOnly || (field.included && (!field.spark_type || !field.target))));
  const detailField = config.fields.find((field) => field.source === detailName);
  const source = sources.find((item) => item.id === config.source_id);

  useEffect(() => {
    if (draftId && createdDraft.current === draftId) {
      createdDraft.current = null;
      return;
    }
    setConnection(initialConnection);
    setNewField('');
    setFieldQuery('');
    setUnconfirmedOnly(false);
    const controller = new AbortController();
    setLoading(true);
    setLoadError('');
    setNotice('');
    setError('');
    setSample(null);
    setPreview(null);
    setReview(null);
    const action = draftId ? request('get', draftApi + '/drafts/' + encodeURIComponent(draftId), undefined, controller.signal)
      : Promise.resolve({ data: null });
    Promise.all([
      request('get', draftApi + '/drafts', undefined, controller.signal),
      request('get', '/api-sources', undefined, controller.signal),
      action,
    ]).then(([list, sourceList, selected]) => {
      if (controller.signal.aborted) return;
      if (!Array.isArray(list.data) || !Array.isArray(sourceList.data) || (draftId && !selected.data?.configuration)) {
        setLoadError('Backend không trả dữ liệu bản nháp hợp lệ. Kiểm tra cấu hình proxy /api và phiên bản backend.');
        return;
      }
      setDrafts(list.data);
      setSources(sourceList.data);
      const saved = selected.data;
      setDraft(saved ? {
        dataset_id: saved.dataset_id, base_version: saved.base_version,
        proposed_version: saved.proposed_version, configuration: saved.configuration,
      } : emptyDraft);
      setRevision(saved?.revision ?? null);
      setDirty(false);
    }).catch((failure) => {
      if (!controller.signal.aborted) {
        const path = failure.config?.url;
        setLoadError((path ? path + ' · ' : '') + messageFor(failure));
        setLoading(false);
        controller.abort();
      }
    }).finally(() => {
      if (!controller.signal.aborted) setLoading(false);
    });
    return () => controller.abort();
  }, [draftId, reload]);

  useEffect(() => {
    if (!dirty) return;
    const warn = (event) => { event.preventDefault(); event.returnValue = ''; };
    const warnOnLink = (event) => {
      const link = event.target.closest?.('a[href]');
      if (!link || link.target || event.ctrlKey || event.metaKey || event.shiftKey || event.altKey) return;
      if (link.href !== window.location.href && !window.confirm('Rời trang và bỏ thay đổi chưa lưu?')) {
        event.preventDefault();
        event.stopPropagation();
      }
    };
    window.addEventListener('beforeunload', warn);
    document.addEventListener('click', warnOnLink, true);
    return () => {
      window.removeEventListener('beforeunload', warn);
      document.removeEventListener('click', warnOnLink, true);
    };
  }, [dirty]);

  function updateDraft(values) {
    setDraft((current) => ({ ...current, ...values }));
    setDirty(true);
    setPreview(null);
    setReview(null);
  }

  function updateConfig(values) {
    updateDraft({ configuration: { ...config, ...values } });
  }

  function updateField(name, values, remove = false) {
    const field = config.fields.find(item => item.source === name);
    const deselect = remove || values.included === false;
    updateConfig({
      fields: remove ? config.fields.filter(item => item !== field)
        : config.fields.map(item => item === field ? { ...item, ...values } : item),
      record_id_field: deselect && config.record_id_field === name ? '' : config.record_id_field,
      updated_at_field: deselect && config.updated_at_field === name ? '' : config.updated_at_field,
      business_key: config.business_key && config.business_key === field.target
        ? (deselect ? '' : values.target ?? field.target) : config.business_key,
      gold_template_version: null,
    });
  }

  async function run(label, action) {
    if (operation.current) return;
    operation.current = true;
    setPending(label);
    setError('');
    setNotice('');
    try {
      await action();
    } catch (failure) {
      setError(messageFor(failure));
    } finally {
      operation.current = false;
      setPending('');
    }
  }

  async function persist() {
    if (!dirty && revision) return { id: draftId, revision };
    const { data } = await request(revision ? 'patch' : 'post', draftApi + '/drafts' + (revision ? '/' + draftId : ''),
      revision ? { ...draft, revision } : draft);
    setDirty(false);
    setRevision(data.revision);
    setReview(null);
    setDrafts((previous) => [data, ...previous.filter((item) => item.id !== data.id)]);
    if (!draftId) {
      createdDraft.current = String(data.id);
      setParams({ view: 'api-model-builder', draft: data.id }, { replace: true });
    }
    return data;
  }

  function save(check) {
    run(check ? 'Đang lưu và kiểm tra mẫu…' : 'Đang lưu…', async () => {
      const saved = await persist();
      if (check) {
        await request('post', draftApi + '/drafts/' + saved.id + '/checks', {
          revision: saved.revision, connection: source ? undefined : await temporaryConnection(),
        });
        await loadReview(saved.id);
      } else setNotice('Đã lưu bản nháp · revision ' + saved.revision);
    });
  }

  async function temporaryConnection() {
    const { url, auth_type, token, ...login } = connection;
    let bearer = token.trim();
    if (auth_type === 'login') {
      const result = await request('post', '/api-sources/authenticate', login);
      bearer = result.data.access_token;
    }
    return { url: url.trim(), bearer_token: bearer || null };
  }

  function takeSample(path = config.records_path) {
    setSample(null);
    run('Đang chạy thử GET…', async () => {
      const { data } = await request('post', draftApi + '/draft-sample', {
        ...(source ? { source_id: source.id } : { connection: await temporaryConnection() }),
        records_path: path, pagination_mode: config.pagination_mode,
      });
      setSample(data);
      if (data.records_path !== null) {
        const existing = new Map(config.fields.map((field) => [field.source, field]));
        for (const field of data.fields) {
          existing.set(field.name, {
            source: field.name, target: field.name.toLowerCase(), included: true, required: false, nullable: true,
            spark_type: ({ integer: 'long', number: 'double', boolean: 'boolean', string: 'string' })[field.observed_type] || null,
            ...existing.get(field.name), observed_type: field.observed_type,
          });
        }
        updateConfig({ records_path: data.records_path, fields: [...existing.values()].slice(0, 100) });
      }
    });
  }

  function validate() {
    setPreview(null);
    run('Đang kiểm tra…', async () => {
      const { data } = await request('post', draftApi + '/draft-preview', draft);
      setPreview(data);
    });
  }

  async function loadReview(id) {
    const { data } = await request('get', draftApi + '/drafts/' + id + '/checks');
    setReview(data);
  }

  function selectKey(key, property, name) {
    updateConfig({ [key]: name, fields: config.fields.map(field => {
      if (!name || !field.included || field[property] !== name) return field;
      return { ...field, required: true, nullable: false,
        spark_type: key === 'updated_at_field' ? 'timestamp' : field.spark_type };
    }) });
  }

  function publish() {
    if (!window.confirm('Phát hành ' + draft.dataset_id + ' · ' + draft.proposed_version + ' vào registry?')) return;
    run('Đang gửi yêu cầu phát hành…', async () => {
      const { data } = await request('post', draftApi + '/drafts/' + draftId + '/release', { revision });
      setReview((current) => ({ ...current, release: data }));
      setNotice(data.status === 'published' ? 'Đã phát hành và xác nhận bundle.' : 'Đã tiếp nhận. Đang chờ xác nhận runtime.');
    });
  }

  function apply() {
    const label = (source.dataset_id || 'Bronze thô') + ' ' + (source.model_version || '') +
      ' → ' + review.release.dataset_id + ' ' + review.release.model_version;
    if (!window.confirm('Áp dụng cho ' + source.name + '? ' + label)) return;
    run('Đang áp dụng…', async () => {
      await request('post', draftApi + '/releases/' + review.release.id + '/apply', {
        source_id: source.id, expected_dataset: source.dataset_id ?? null, expected_version: source.model_version ?? null,
      });
      const { data } = await request('get', '/api-sources');
      setSources(data);
      setNotice('Đã áp dụng phiên bản. Dữ liệu chưa được đồng bộ.');
    });
  }

  const latest = review?.checks.find((check) => check.revision === revision);
  const included = config.fields.filter(field => field.included);
  const canConnect = source || (connection.url.trim() &&
    (connection.auth_type === 'none' || (connection.auth_type === 'bearer' ? connection.token.trim() :
      connection.login_url.trim() && connection.username.trim() && connection.password)));
  const validName = /^[A-Za-z_][A-Za-z0-9_]{0,95}$/.test(newField) && !config.fields.some(field => field.source === newField);

  return (
    <section className="admin-page">
      <div className="admin-page-heading">
        <div><Link className="admin-button mb-2" to={modelsUrl}>Về danh mục mô hình</Link>
          <h1>Đăng ký mô hình API</h1>
          <p>{draftId ? 'Bản nháp #' + draftId + (revision ? ' · revision ' + revision : '') : 'Bản nháp mới'}</p>
        </div>
        {draftId && <Link className="admin-button" to={builderUrl}>Bản nháp mới</Link>}
      </div>
      {loading ? <p className="admin-state" role="status">Đang tải bản nháp…</p> : loadError ? (
        <div className="admin-state" role="alert">{loadError} <button className="admin-button" onClick={() => setReload(reload + 1)}>Thử lại</button></div>
      ) : <>
        {!!drafts.length && <div className="admin-toolbar px-0">
          <label htmlFor="api-model-draft">Bản nháp đã lưu</label>
          <select className="admin-input" id="api-model-draft" value={draftId || ''} disabled={!!pending} onChange={(event) => {
            if (dirty && !window.confirm('Mở bản nháp khác và bỏ thay đổi chưa lưu?')) return;
            const id = event.target.value;
            setParams(id ? { view: 'api-model-builder', draft: id } : { view: 'api-model-builder' });
          }}>
            <option value="">Bản nháp mới</option>
            {drafts.map((item) => <option value={item.id} key={item.id}>{item.dataset_id || 'Chưa đặt tên'} · #{item.id}</option>)}
          </select>
        </div>}
        <fieldset disabled={!!pending} className="admin-builder-body" aria-busy={!!pending}>
          <div className="model-workspace">
            <aside className="admin-panel admin-form">
              <h2><Cable size={18}/> Kết nối API</h2>
              <label>Nguồn API<select className="admin-input" value={config.source_id || ''} onChange={(event) => {
                const item = sources.find((entry) => String(entry.id) === event.target.value);
                setSample(null);
                setConnection(initialConnection);
                setFieldQuery('');
                setUnconfirmedOnly(false);
                updateConfig({ source_id: item?.id ?? null, pagination_mode: item?.metadata_info?.pagination_mode || 'none',
                  records_path: item?.metadata_info?.records_path || null, fields: [], record_id_field: '', updated_at_field: '', business_key: '', gold_template_version: null });
              }}>
                <option value="">Nhập URL để chạy thử</option>
                {sources.map((item) => <option key={item.id} value={item.id}>{item.name}</option>)}
              </select></label>
              {!source && <ConnectionInputs value={connection} onChange={next => {
                if (next.url !== connection.url && sample) {
                  if (!window.confirm('Đổi URL sẽ bỏ mẫu và các trường hiện tại. Tiếp tục?')) return;
                  updateConfig({ records_path: null, fields: [], record_id_field: '', updated_at_field: '',
                    business_key: '', gold_template_version: null });
                }
                setSample(null);
                setReview(null);
                setConnection(next.url === connection.url ? next : { ...next, token: '', password: '' });
              }}/>}
              {source && <code className="break-all">GET {source.url}</code>}
              {source && <p>Xác thực đã lưu: {source.auth_type === 'none' ? 'Không yêu cầu' : source.credential_configured ? 'Đã cấu hình' : 'Cần cấu hình'}</p>}
              <label>Phân trang<select className="admin-input" value={config.pagination_mode} onChange={(event) => {
                setSample(null); updateConfig({ pagination_mode: event.target.value });
              }}>
                <option value="none">Không phân trang</option><option value="cursor">Cursor</option>
                <option value="page">Số trang</option><option value="offset">Offset</option>
              </select></label>
              <button className="admin-button admin-primary" disabled={!canConnect} onClick={() => takeSample()}>
                <Play size={16}/>Chạy thử GET
              </button>
              {!source && <small>Chạy thử không tạo nguồn API. Bản nháp chỉ lưu cấu hình mô hình. Khi mở lại, nhập URL và thông tin xác thực để chạy thử.</small>}
              {sample && <><h2><Braces size={18}/> JSON mẫu</h2>
              {sample && <label>Đường dẫn bản ghi<select className="admin-input" value={config.records_path ?? '__choose'} onChange={(event) => updateConfig({
                records_path: event.target.value === '__choose' ? null : event.target.value,
                fields: [], record_id_field: '', updated_at_field: '', business_key: '', gold_template_version: null,
              })}>
                <option value="__choose">Chọn mảng bản ghi</option>
                {sample.paths.map((path) => <option key={path} value={path}>{path || 'Mảng ở gốc'}</option>)}
              </select></label>}
              {sample && <p role="status">{sample.records_path !== config.records_path ? 'Lấy mẫu lại để kiểm tra đường dẫn đã chọn.' :
                sample.row_count ? `${sample.row_count} dòng mẫu · ${sample.pages_checked} trang đã kiểm tra` :
                sample.paths.length > 1 && sample.records_path === null ? 'Có nhiều mảng. Chọn đường dẫn rồi lấy mẫu lại.' : 'Chưa có bản ghi để suy ra schema.'}</p>}
              {!!sample?.sample.length && sample.records_path === config.records_path && <details open><summary>Xem JSON đã che</summary><pre className="admin-model-config" tabIndex={0}>{JSON.stringify(sample.sample, null, 2)}</pre></details>}
              <small>Giá trị khác null đã được che. Mẫu giới hạn tối đa 100 trường.</small></>}
            </aside>
            <div className="model-editor">
              <section className="admin-panel">
                <div className="admin-panel-header">
                  <h2><Table2 size={18}/> Trường dữ liệu</h2>
                  <span>{included.length} / {config.fields.length} đã chọn</span>
                </div>
                <div className="admin-form">
              {!!config.fields.length && <div className="admin-toolbar px-0">
                <input className="admin-input" placeholder="Tìm trường…" aria-label="Tìm trường nguồn" value={fieldQuery} onChange={(event) => setFieldQuery(event.target.value)} />
                <label className="!flex items-center"><input type="checkbox" checked={unconfirmedOnly} onChange={(event) => setUnconfirmedOnly(event.target.checked)} /> Chưa đủ thông tin</label>
              </div>}
              {!visibleFields.length ? <p>{config.fields.length ? 'Không có trường khớp bộ lọc.' : 'Chưa có trường. Chạy thử API để lấy trường từ JSON.'}</p> : <div className="admin-grid-scroll" role="region" aria-label="Ánh xạ trường" tabIndex={0}>
                <table className="admin-grid"><thead><tr>{['Dùng', 'Trường nguồn', 'Kiểu quan sát', 'Cột đích', 'Kiểu đích', 'Chi tiết'].map((title) => <th key={title} scope="col">{title}</th>)}</tr></thead>
                  <tbody>{visibleFields.map((field) => <tr key={field.source}>
                    <td><input type="checkbox" aria-label={'Dùng ' + field.source} checked={field.included} onChange={(event) => updateField(field.source, { included: event.target.checked })} /></td>
                    <td><code>{field.source}</code></td><td>{field.observed_type}</td>
                    <td><input className="admin-input" aria-label={'Cột đích ' + field.source} value={field.target} onChange={(event) => updateField(field.source, { target: event.target.value })} /></td>
                    <td><select className="admin-input" aria-label={'Kiểu đích ' + field.source} value={field.spark_type || ''} onChange={(event) => updateField(field.source, { spark_type: event.target.value || null })}>
                      <option value="">Chưa xác nhận</option>{types.map((type) => <option key={type}>{type}</option>)}
                    </select></td>
                    <td><button className="admin-button" onClick={() => { setDetailName(field.source); fieldDetails.current.showModal(); }}>Ràng buộc</button></td>
                  </tr>)}</tbody>
                </table>
              </div>}
                  {(source || sample || config.fields.length > 0) && <div className="flex flex-wrap gap-2">
                    <input className="admin-input flex-1" aria-label="Tên trường mới" placeholder="Tên trường mới" value={newField}
                      onChange={event => setNewField(event.target.value.trim())}/>
                    <button className="admin-button" disabled={!validName || config.fields.length >= 100} onClick={() => {
                      updateConfig({ fields: [...config.fields, { source: newField, target: newField.toLowerCase(),
                        included: true, required: false, nullable: true, spark_type: null, observed_type: 'unknown' }] });
                      setNewField('');
                      setFieldQuery('');
                      setUnconfirmedOnly(false);
                    }}><Plus size={16}/> Thêm trường</button>
                    {newField && !validName && <small>Tên phải duy nhất, tối đa 96 ký tự A–Z, a–z, 0–9 hoặc _, không bắt đầu bằng số.</small>}
                    {config.fields.length >= 100 && <small>Đã đạt giới hạn 100 trường.</small>}
                  </div>}
                </div>
              </section>
              <section className="admin-panel admin-form">
                <h2>Đăng ký mô hình</h2>
                <div className="model-keys">
              <label>Dataset ID<input className="admin-input" placeholder="education.ten_dataset" value={draft.dataset_id} onChange={(event) => updateDraft({ dataset_id: event.target.value })} /></label>
              <label>Phiên bản đề xuất<input className="admin-input" placeholder="1.0.0" value={draft.proposed_version} onChange={(event) => updateDraft({ proposed_version: event.target.value })} /></label>
              <label>Tầng cao nhất<select className="admin-input" value={config.layer} onChange={(event) => updateConfig({ layer: event.target.value, gold_template_version: null })}>
                <option value="bronze">Bronze · dữ liệu thô</option><option value="silver">Silver · snapshot</option><option value="gold">Gold · mẫu có sẵn</option>
              </select></label>
              {config.layer !== 'bronze' && <>
                {[['record_id_field', 'Trường record ID', 'source'], ['updated_at_field', 'Trường thời gian cập nhật', 'source'], ['business_key', 'Khóa nghiệp vụ', 'target']].map(([key, title, property]) => (
                  <label key={key}>{title}<select className="admin-input" value={config[key]} onChange={(event) => selectKey(key, property, event.target.value)}>
                    <option value="">Chưa xác nhận</option>
                    {[...new Set(config.fields.filter((field) => field.included && field[property]).map((field) => field[property]))].map((name) => <option key={name}>{name}</option>)}
                  </select></label>
                ))}
              </>}
                </div>
                {config.layer === 'bronze' ? <p>Bronze chỉ lưu dữ liệu thô. Chọn Silver hoặc Gold để cấu hình mô hình.</p> :
                  <small>Các trường khóa sẽ bắt buộc và không cho phép null. Trường cập nhật dùng kiểu timestamp.</small>}
                {config.layer === 'silver' && <p>Backend yêu cầu xác nhận GX và đích Silver trước khi cho phép phát hành.</p>}
              <div><button className="admin-button" onClick={validate}>Kiểm tra cấu hình</button></div>
              {preview && <div className="admin-panel admin-form">
                <p>Đích dự kiến: <strong>{preview.destination || 'Chưa xác định'}</strong></p>
                {preview.errors.length > 0 && <ul className="admin-error list-disc pl-5" aria-label="Lỗi cấu hình">{preview.errors.map((item) => <li key={item}>{item}</li>)}</ul>}
                {preview.missing.length > 0 && <ul className="list-disc pl-5" aria-label="Điều kiện còn thiếu">{preview.missing.map((item) => <li key={item}>{item}</li>)}</ul>}
                {config.layer === 'gold' && (preview.templates.length ? <div>
                  {preview.templates.map((item) => <button type="button" className="admin-button mr-2" key={item.version}
                    onClick={() => updateConfig({ gold_template_version: item.version })}>Chọn {item.version} · {item.destination}</button>)}
                </div> : <p>Chưa có mẫu Gold tương thích. Có thể chọn Bronze hoặc Silver.</p>)}
                {config.layer === 'gold' && config.gold_template_version && <p>Đã chọn mẫu {config.gold_template_version}.</p>}
                {preview.yaml && <details><summary>YAML dự kiến</summary><pre className="admin-model-config" tabIndex={0}>{preview.yaml}</pre></details>}
                <details><summary>JSON Schema dự kiến</summary><pre className="admin-model-config" tabIndex={0}>{JSON.stringify(preview.json_schema, null, 2)}</pre></details>
              </div>}
              {config.layer === 'gold' && config.gold_template_version && !preview && <p>Mẫu đã chọn: {config.gold_template_version}. Kiểm tra lại để xem cấu hình.</p>}
                {revision && !dirty && !review && <button className="admin-button" onClick={() => run('Đang tải…', () => loadReview(draftId))}>Xem kết quả và trạng thái phát hành</button>}
                {review && <>
              {latest ? <>
                <p><strong>{latest.report.status === 'passed' ? 'Đạt trên mẫu' : 'Kiểm tra chưa đạt'}</strong>
                  {' · '}{latest.report.valid}/{latest.report.total} dòng hợp lệ</p>
                {latest.report.checks.map((item) => <p key={item}>{item}</p>)}
                {latest.report.issues.map(({ row, issues }) => (
                  <p key={row}>Dòng mẫu {row}: {issues.map(({ field, code }) => [field, {
                    schema: 'Sai cấu trúc hoặc kiểu dữ liệu', required_control_field: 'Thiếu trường bắt buộc',
                    integer_overflow: 'Số nguyên vượt phạm vi', missing_key: 'Thiếu khóa', duplicate_key: 'Khóa trùng',
                  }[code]].filter(Boolean).join(' · ')).join(', ')}</p>
                ))}
                {!!latest.report.sample.length && <details><summary>Mẫu đã che</summary>
                  <pre className="admin-model-config">{JSON.stringify(latest.report.sample, null, 2)}</pre></details>}
              </> : <p>Revision này chưa có kết quả kiểm tra.</p>}
              {review?.checks.some((check) => check.revision !== revision) && <p>Kết quả của revision cũ đã hết hiệu lực.</p>}
                {config.layer === 'bronze' ? null : !review.deployment_configured ? <p>Chưa cấu hình dịch vụ Git và xác nhận runtime.</p> :
                  review.release?.status === 'published' ? <p>Đã phát hành · Git {review.release.git_commit}</p> :
                    <div>
                      <button className="admin-button admin-primary" disabled={latest?.report.status !== 'passed'} onClick={publish}>
                        {review.release ? 'Kiểm tra lại phát hành' : 'Đăng ký vào registry'}
                      </button>
                      {latest?.report.status !== 'passed' && <p>Cần kiểm thử đạt trên revision này.</p>}
                    </div>}
              {review?.release?.status === 'published' && !source &&
                <Link className="admin-button" to="/admin?view=api-sources">Mở Nguồn API để tạo nguồn</Link>}
              {review?.release?.status === 'published' && source && <>
                <div><button className="admin-button" onClick={apply}>Áp dụng phiên bản</button></div>
                <Link className="admin-button" to={'/admin?' + new URLSearchParams({ view: 'api-sources', source: source.id })}>Về nguồn để Sync</Link>
              </>}
                </>}
              </section>
            </div>
          </div>
        </fieldset>
        <div className="admin-toolbar admin-builder-footer">
          {error && <p className="mr-auto" role="alert">{error}</p>}
          {(notice || pending) && <p className="mr-auto" role="status">{notice || pending}</p>}
          <button className="admin-button" disabled={!!pending || (!source && !config.fields.length)} onClick={() => save(false)}>Lưu bản nháp</button>
          <button className="admin-button admin-primary" disabled={!!pending || !canConnect || (!source && !config.fields.length)} onClick={() => save(true)}>Lưu và kiểm tra mẫu</button>
        </div>
      </>}
      <dialog ref={fieldDetails} className="admin-confirm" aria-labelledby="model-field-heading">
        <h2 id="model-field-heading">Ràng buộc · {detailName}</h2>
        {detailField && <div className="admin-toolbar">
          <label><input type="checkbox" checked={detailField.required} onChange={(event) => updateField(detailName, { required: event.target.checked })} /> Bắt buộc có trường</label>
          <label><input type="checkbox" checked={detailField.nullable} onChange={(event) => updateField(detailName, { nullable: event.target.checked })} /> Cho phép null</label>
        </div>}
        <button className="admin-button" onClick={() => {
          if (!window.confirm('Xóa trường ' + detailName + ' khỏi bản nháp?')) return;
          updateField(detailName, {}, true);
          fieldDetails.current.close();
        }}>Xóa trường</button>
        <button className="admin-button" onClick={() => fieldDetails.current.close()}>Đóng</button>
      </dialog>
    </section>
  );
}
