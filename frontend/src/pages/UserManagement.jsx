import React, { useEffect, useRef, useState } from 'react';
import axios from 'axios';
import { MoreHorizontal, Plus, X } from 'lucide-react';
import { Badge } from '../components/ui';

const API_URL = import.meta.env.VITE_API_URL || 'http://localhost:8000/api';
const emptyForm = { username: '', password: '', full_name: '', email: '', role: 'user' };
const roleName = (role) => ({ admin: 'Quản trị viên', user: 'Cán bộ' })[role] || role;
const auth = () => ({ headers: { Authorization: 'Bearer ' + localStorage.getItem('token') } });

function errorMessage(error, fallback) {
  const detail = error.response?.data?.detail;
  if (typeof detail === 'string') return detail;
  if (Array.isArray(detail)) return detail.map(({ msg }) => msg).filter(Boolean).join(' · ') || fallback;
  return fallback;
}

export default function UserManagement() {
  const [users, setUsers] = useState([]);
  const [loading, setLoading] = useState(true);
  const [listError, setListError] = useState('');
  const [success, setSuccess] = useState('');
  const [query, setQuery] = useState('');
  const [role, setRole] = useState('');
  const [status, setStatus] = useState('');
  const [form, setForm] = useState(emptyForm);
  const [action, setAction] = useState(null);
  const [typedUsername, setTypedUsername] = useState('');
  const [mutationError, setMutationError] = useState('');
  const [pending, setPending] = useState(false);
  const busy = useRef(false);
  const drawer = useRef(null);
  const confirmation = useRef(null);
  const options = useRef(null);
  const [selectedUser, setSelectedUser] = useState(null);

  async function fetchUsers(signal) {
    setLoading(true);
    setListError('');
    try {
      const { data } = await axios.get(API_URL + '/users', { ...auth(), signal });
      if (!signal?.aborted) setUsers(data);
    } catch (error) {
      if (!signal?.aborted) setListError(errorMessage(error, 'Không thể tải danh sách tài khoản.'));
    } finally {
      if (!signal?.aborted) setLoading(false);
    }
  }

  useEffect(() => {
    const controller = new AbortController();
    fetchUsers(controller.signal);
    return () => controller.abort();
  }, []);

  const visibleUsers = users.filter((user) => (
    (!role || user.role === role) &&
    (!status || String(user.is_active) === status) &&
    [user.username, user.full_name, user.email].some((value) => (value || '').toLowerCase().includes(query.trim().toLowerCase()))
  ));

  async function submit(event, creating) {
    event.preventDefault();
    if (busy.current || (!creating && (!action || (action.kind === 'delete' && typedUsername !== action.user.username)))) return;
    busy.current = true;
    setPending(true);
    setMutationError('');
    setSuccess('');
    try {
      if (creating) {
        await axios.post(API_URL + '/users', {
          ...form, username: form.username.trim(), full_name: form.full_name.trim() || null,
          email: form.email.trim() || null,
        }, auth());
        setSuccess('Đã tạo tài khoản ' + form.username.trim() + '.');
        setForm(emptyForm);
        drawer.current?.close();
      } else {
        const { user, kind, nextRole } = action;
        const url = API_URL + '/users/' + user.id;
        if (kind === 'delete') await axios.delete(url, auth());
        if (kind === 'role') await axios.put(url + '/role', { role: nextRole }, auth());
        if (kind === 'toggle') await axios.put(url + '/toggle-active', {}, auth());
        setSuccess('Đã ' + action.label.toLowerCase() + ' cho tài khoản ' + user.username + '.');
        confirmation.current?.close();
      }
      await fetchUsers();
    } catch (error) {
      setMutationError(errorMessage(error, 'Thao tác chưa hoàn tất. Vui lòng thử lại.'));
    } finally {
      busy.current = false;
      setPending(false);
    }
  }

  function confirm(user, kind) {
    const nextRole = user.role === 'admin' ? 'user' : 'admin';
    const label = kind === 'role' ? 'Đổi vai trò' : kind === 'delete' ? 'Xóa tài khoản' : user.is_active ? 'Khóa tài khoản' : 'Mở khóa tài khoản';
    const detail = kind === 'role' ?
      roleName(user.role) + ' → ' + roleName(nextRole) + '. ' + (nextRole === 'admin' ? 'Tài khoản sẽ có quyền vào phân hệ quản trị.' : 'Tài khoản sẽ mất quyền vào phân hệ quản trị.') :
      kind === 'delete' ? 'Tài khoản sẽ bị xóa khỏi hệ thống.' :
        user.is_active ? 'Tài khoản sẽ bị vô hiệu hóa.' : 'Tài khoản sẽ được kích hoạt lại.';
    options.current.close();
    setAction({ user, kind, nextRole, label, detail });
    setTypedUsername('');
    setMutationError('');
    confirmation.current.showModal();
  }

  const preventCancelWhilePending = (event) => { if (busy.current) event.preventDefault(); };

  return (
    <section className="admin-page">
      <div className="admin-page-heading">
        <div><h1>Quản lý người dùng</h1><p>Quản lý tài khoản và quyền truy cập hệ thống.</p></div>
        <button type="button" className="admin-button admin-primary" disabled={pending}
          onClick={() => { setMutationError(''); drawer.current.showModal(); }}><Plus size={16} />Tạo tài khoản</button>
      </div>
      {success && <p role="status" className="admin-notice">{success}</p>}
      <div className="admin-panel" aria-busy={loading}>
        <div className="admin-toolbar">
          <input className="admin-input" aria-label="Tìm tài khoản" placeholder="Tìm tài khoản…" value={query} onChange={(e) => setQuery(e.target.value)} />
          <select className="admin-input" aria-label="Lọc theo vai trò" value={role} onChange={(e) => setRole(e.target.value)}>
            <option value="">Mọi vai trò</option><option value="admin">Quản trị viên</option><option value="user">Cán bộ</option>
          </select>
          <select className="admin-input" aria-label="Lọc theo trạng thái" value={status} onChange={(e) => setStatus(e.target.value)}>
            <option value="">Mọi trạng thái</option><option value="true">Hoạt động</option><option value="false">Bị khóa</option>
          </select>
        </div>
        {loading ? <p role="status" className="admin-state">Đang tải tài khoản…</p> :
          listError ? <div role="alert" className="admin-state">{listError} <button type="button" className="admin-button" onClick={() => fetchUsers()}>Thử lại</button></div> :
            !visibleUsers.length ? <p className="admin-state">{users.length ? 'Không có tài khoản khớp bộ lọc.' : 'Chưa có tài khoản.'}</p> :
              <div className="admin-grid-scroll" role="region" aria-label="Danh sách tài khoản" tabIndex={0}>
                <table className="admin-grid"><thead><tr>
                  {['Tài khoản', 'Họ tên / Email', 'Vai trò', 'Trạng thái', 'Ngày tạo', 'Thao tác'].map((label) => <th scope="col" key={label}>{label}</th>)}
                </tr></thead><tbody>
                  {visibleUsers.map((user) => <tr key={user.id}>
                    <td><div className="admin-identity"><b aria-hidden="true">{user.username.charAt(0).toUpperCase()}</b><strong>{user.username}</strong></div></td>
                    <td>{user.full_name || '—'}{user.email && <span className="block text-ink-500">{user.email}</span>}</td>
                    <td><span className={user.role === 'admin' ? 'admin-role' : ''}>{roleName(user.role)}</span></td>
                    <td><Badge tone={user.is_active ? 'success' : 'ink'} dot>{user.is_active ? 'Hoạt động' : 'Bị khóa'}</Badge></td>
                    <td>{user.created_at ? new Date(user.created_at).toLocaleDateString('vi-VN') : '—'}</td>
                    <td><button className="admin-icon-button" type="button" aria-label={'Thao tác cho ' + user.username} disabled={pending}
                      onClick={() => { setSelectedUser(user); options.current.showModal(); }}><MoreHorizontal size={18} /></button></td>
                  </tr>)}
                </tbody></table>
              </div>}
      </div>
      <dialog ref={drawer} className="admin-drawer admin-right" aria-labelledby="new-account-heading" onCancel={preventCancelWhilePending}>
        <div className="admin-panel-header">
          <h2 id="new-account-heading">Tạo tài khoản</h2>
          <button type="button" className="admin-icon-button" aria-label="Đóng biểu mẫu" disabled={pending} onClick={() => drawer.current.close()}><X size={18} /></button>
        </div>
        <form className="admin-form" onSubmit={(event) => submit(event, true)}>
          <label>Tên đăng nhập *<input autoFocus className="admin-input" autoComplete="off" required minLength={3} value={form.username} onChange={(e) => setForm({ ...form, username: e.target.value })} /></label>
          <label>Mật khẩu *<input className="admin-input" type="password" autoComplete="new-password" required minLength={6} value={form.password} onChange={(e) => setForm({ ...form, password: e.target.value })} /></label>
          <label>Họ và tên<input className="admin-input" value={form.full_name} onChange={(e) => setForm({ ...form, full_name: e.target.value })} /></label>
          <label>Email<input className="admin-input" type="email" value={form.email} onChange={(e) => setForm({ ...form, email: e.target.value })} /></label>
          <label>Vai trò<select className="admin-input" value={form.role} onChange={(e) => setForm({ ...form, role: e.target.value })}>
            <option value="user">Cán bộ</option><option value="admin">Quản trị viên</option>
          </select></label>
          {mutationError && <p role="alert" className="admin-error">{mutationError}</p>}
          <button type="submit" className="admin-button admin-primary" disabled={pending}>{pending ? 'Đang tạo…' : 'Tạo tài khoản'}</button>
        </form>
      </dialog>
      <dialog ref={options} className="admin-confirm" aria-labelledby="account-actions-heading">
        <h2 id="account-actions-heading">Thao tác · {selectedUser?.username}</h2>
        <div className="admin-form px-0">
          <button type="button" className="admin-button" autoFocus onClick={() => options.current.close()}>Hủy</button>
          <button type="button" className="admin-button" onClick={() => confirm(selectedUser, 'role')}>Đổi vai trò</button>
          <button type="button" className="admin-button" onClick={() => confirm(selectedUser, 'toggle')}>{selectedUser?.is_active ? 'Khóa tài khoản' : 'Mở khóa tài khoản'}</button>
          {selectedUser?.username !== localStorage.getItem('username') &&
            <button type="button" className="admin-button admin-error" onClick={() => confirm(selectedUser, 'delete')}>Xóa tài khoản</button>}
        </div>
      </dialog>
      <dialog ref={confirmation} className="admin-confirm" aria-labelledby="confirm-account-heading" onCancel={preventCancelWhilePending}>
        <h2 id="confirm-account-heading">{action?.label}</h2>
        <p className="mt-2"><strong>{action?.user.username}</strong> · {action?.detail}</p>
        <form className="admin-form px-0 pb-0" onSubmit={(event) => submit(event, false)}>
          {action?.kind === 'delete' && <label>Nhập tên đăng nhập để xác nhận<input className="admin-input" value={typedUsername} onChange={(e) => setTypedUsername(e.target.value)} autoComplete="off" /></label>}
          {mutationError && <p role="alert" className="admin-error">{mutationError}</p>}
          <div className="flex justify-end gap-2">
            <button autoFocus type="button" className="admin-button" disabled={pending} onClick={() => confirmation.current.close()}>Hủy</button>
            <button type="submit" className={'admin-button ' + (action?.kind === 'delete' ? 'admin-danger' : 'admin-primary')} disabled={pending || (action?.kind === 'delete' && typedUsername !== action.user.username)}>
              {pending ? 'Đang xử lý…' : 'Xác nhận'}
            </button>
          </div>
        </form>
      </dialog>
    </section>
  );
}
