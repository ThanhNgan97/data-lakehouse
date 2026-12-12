import React, { lazy, Suspense, useEffect, useRef, useState } from 'react';
import { Link, useSearchParams } from 'react-router-dom';
import { Menu, PanelLeftClose, PanelLeftOpen, X } from 'lucide-react';
import CatalogHistoryTimeline from './CatalogHistoryTimeline';
import PipelineDataExplorer from './Pipelinedataexplorer';
import UserManagement from './UserManagement';
import ApiConnection from './ApiConnection';
import AdminApiModels from './AdminApiModels';
import UploadHistory from './UploadHistory';
import Icon from '../components/icons';
import './admin.css';

const AdminApiModelBuilder = lazy(() => import('./AdminApiModelBuilder'));
const AdminApiModelEvolution = lazy(() => import('./AdminApiModelEvolution'));

const sections = [
  { key: 'dashboard', icon: 'grid', label: 'Báo cáo tổng hợp', group: 'Phân tích dữ liệu' },
  { key: 'pipeline', icon: 'layers', label: 'Dữ liệu Pipeline', Component: PipelineDataExplorer },
  { key: 'api-sources', icon: 'api', label: 'Nguồn API', Component: ApiConnection, group: 'Tích hợp dữ liệu' },
  { key: 'api-models', icon: 'file', label: 'Mô hình API', Component: AdminApiModels },
  { key: 'api-model-builder', icon: 'file', label: 'Đăng ký mô hình API', Component: AdminApiModelBuilder, hidden: true },
  { key: 'api-model-evolution', icon: 'file', label: 'Kiểm tra schema mới', Component: AdminApiModelEvolution, hidden: true },
  { key: 'catalog', icon: 'gitBranch', label: 'Lịch sử Branch/Merge', Component: CatalogHistoryTimeline },
  { key: 'history', icon: 'history', label: 'Lịch sử tải lên', Component: UploadHistory },
  { key: 'users', icon: 'users', label: 'Quản lý người dùng', Component: UserManagement, group: 'Hệ thống' },
];

export default function AdminDashboard() {
  const [params] = useSearchParams();
  const { key, label, Component } = sections.find((item) => item.key === params.get('view')) || sections[0];
  const [collapsed, setCollapsed] = useState(() => {
    const saved = localStorage.getItem('admin.sidebar.collapsed');
    return saved === null ? window.matchMedia('(max-width: 1023px)').matches : saved === 'true';
  });
  const drawer = useRef(null);
  const username = localStorage.getItem('username') || 'admin';
  const supersetUrl = import.meta.env.VITE_SUPERSET_DASHBOARD_URL ||
    'http://172.16.20.144:8088/superset/dashboard/1/?standalone=3';
  const safeSupersetUrl = URL.canParse(supersetUrl, window.location.href) &&
    ['http:', 'https:'].includes(new URL(supersetUrl, window.location.href).protocol);

  useEffect(() => {
    const desktop = window.matchMedia('(min-width: 768px)');
    const closeOnDesktop = () => { if (desktop.matches) drawer.current?.close(); };
    desktop.addEventListener('change', closeOnDesktop);
    return () => desktop.removeEventListener('change', closeOnDesktop);
  }, []);

  function toggleRail() {
    localStorage.setItem('admin.sidebar.collapsed', String(!collapsed));
    setCollapsed(!collapsed);
  }

  function logout() {
    localStorage.removeItem('token');
    localStorage.removeItem('role');
    window.location.replace('/login');
  }

  function navigation(mobile) {
    return <>
      <div className="admin-brand">
        <img src="/CUSC Logo Series.png" alt="CUSC" />
        <span>CUSC Analysis Platform</span>
        {mobile && <button className="admin-icon-button" aria-label="Đóng menu quản trị" onClick={() => drawer.current.close()}><X size={18} /></button>}
      </div>
      <nav aria-label="Quản trị hệ thống">
        {sections.filter((item) => !item.hidden).map((item) => (
          <React.Fragment key={item.key}>
          {item.group && <p className="admin-nav-group">{item.group}</p>}
          <Link to={item.key === 'dashboard' ? '/admin' : '/admin?view=' + item.key}
            aria-current={(key === item.key || ((key === 'api-model-builder' || key === 'api-model-evolution') && item.key === 'api-models')) ? 'page' : undefined} aria-label={item.label} title={item.label}
            onClick={() => { if (mobile) drawer.current.close(); }}>
            <Icon name={item.icon} className="h-[18px] w-[18px]" />
            <span>{item.label}</span>
          </Link>
          </React.Fragment>
        ))}
      </nav>
      <div className="admin-account">
        <div title={username} className="admin-identity">
          <b aria-hidden="true">{username.charAt(0).toUpperCase()}</b>
          <span><strong>{username}</strong><small>Quản trị viên</small></span>
        </div>
        <button className="admin-icon-button" type="button" aria-label="Đăng xuất" title="Đăng xuất" onClick={logout}>
          <Icon name="logOut" className="h-4 w-4" />
        </button>
      </div>
    </>;
  }

  return (
    <div className="admin-shell">
      <aside className="admin-rail" data-collapsed={collapsed}>{navigation(false)}</aside>
      <dialog ref={drawer} className="admin-drawer admin-mobile-nav" aria-label="Menu quản trị"
        onClick={(event) => { if (event.target === event.currentTarget) drawer.current.close(); }}>
        <div className="admin-drawer-body">{navigation(true)}</div>
      </dialog>
      <div className="admin-workspace">
        <header className="admin-topbar">
          <button className="admin-icon-button admin-desktop-toggle" type="button" onClick={toggleRail}
            aria-label={collapsed ? 'Mở rộng thanh điều hướng' : 'Thu gọn thanh điều hướng'} aria-expanded={!collapsed}
            title={collapsed ? 'Mở rộng thanh điều hướng' : 'Thu gọn thanh điều hướng'}>
            {collapsed ? <PanelLeftOpen size={18} /> : <PanelLeftClose size={18} />}
          </button>
          <button className="admin-icon-button admin-mobile-toggle" type="button" onClick={() => drawer.current.showModal()} aria-label="Mở menu quản trị">
            <Menu size={18} />
          </button>
          <span>Quản trị</span><span aria-hidden="true">/</span><strong>{label}</strong>
        </header>
        <main className="admin-main" id="admin-content">
          {Component ? <Suspense fallback={<p className="admin-state" role="status">Đang tải…</p>}><Component admin /></Suspense> : (
            <section className="admin-report">
              <div className="admin-page-heading">
                <div><h1>Báo cáo tổng hợp</h1><p>Báo cáo thường niên chất lượng giáo dục</p></div>
                {safeSupersetUrl && <a className="admin-button" href={supersetUrl} target="_blank" rel="noreferrer">
                  Mở trong Superset <Icon name="externalLink" className="h-4 w-4" />
                </a>}
              </div>
              {safeSupersetUrl ? <iframe src={supersetUrl} title="Báo cáo Apache Superset" /> :
                <p role="alert">URL báo cáo Superset không hợp lệ.</p>}
            </section>
          )}
        </main>
      </div>
    </div>
  );
}
