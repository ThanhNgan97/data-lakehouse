import React, { useState, useRef, useEffect, useCallback, useMemo } from "react";
import { useNavigate } from "react-router-dom";
import axios from "axios";
import Icon from "../components/icons";
import { Badge, Card, LakehouseMark } from "../components/ui";

const API_URL = import.meta.env.VITE_API_URL || "http://localhost:8000/api";
const defaultSupersetUrl =
  import.meta.env.VITE_SUPERSET_DASHBOARD_URL ||
  "http://localhost:8088/superset/dashboard/1/?standalone=3";
const SUPERSET_BASE_URL = import.meta.env.VITE_SUPERSET_BASE_URL || "http://localhost:8088";
const authHeader = () => ({
  Authorization: `Bearer ${localStorage.getItem("token")}`,
});

const dashboardUrlWithPeriod = (baseUrl, filterField, periodValues, quarter, year) => {
  if (!baseUrl || !filterField || (!quarter && !year)) return baseUrl;
  const selectedValues = periodValues.filter((value) => {
    const text = String(value);
    const valueQuarter = text.match(/Q([1-4])/i)?.[1] || "";
    const valueYear = text.match(/(?:19|20)\d{2}/)?.[0] || "";
    return (!quarter || valueQuarter === quarter) && (!year || valueYear === year);
  });
  if (!selectedValues.length) return baseUrl;
  const url = new URL(baseUrl, window.location.origin);
  const filters = JSON.parse(url.searchParams.get("preselect_filters") || "{}");
  Object.values(filters).forEach((chartFilter) => {
    chartFilter[filterField] = selectedValues;
  });
  url.searchParams.set("preselect_filters", JSON.stringify(filters));
  return url.toString();
};

/* Nhãn + màu (tone Badge) cho từng trạng thái pipeline/upload */
const STATUS_CONFIG = {
  pending: { label: "Đang chờ", tone: "ink" },
  uploaded: { label: "Đã upload", tone: "lake" },
  triggered: { label: "Pipeline đang chạy", tone: "warn" },
  trigger_failed: { label: "Chưa kích hoạt pipeline", tone: "warn" },
  upload_failed: { label: "Upload thất bại", tone: "danger" },
  running: { label: "Pipeline đang chạy", tone: "warn" },
  success: { label: "Hoàn thành", tone: "success" },
  failed: { label: "Pipeline lỗi", tone: "danger" },
  queued: { label: "Đang xếp hàng", tone: "lake" },
  unreachable: { label: "Airflow offline", tone: "ink" },
  already_processed: { label: "Đã xử lý trước đó", tone: "success" },
  already_processing: { label: "Đang được xử lý", tone: "warn" },
};

/* Mỗi bước pipeline gắn đúng tông màu của tầng dữ liệu tương ứng —
   Bronze / Silver / Gold theo đúng kiến trúc Medallion, bước dự đoán
   dùng màu "lake" (phân tích/insight). */
const PIPELINE_TASKS = [
  {
    id: "ingest_bronze",
    label: "Extract",
    sub: "Bronze",
    tone: "bronze",
    dot: "bg-bronze-500",
  },
  {
    id: "bronze_to_silver",
    label: "Transform",
    sub: "Silver",
    tone: "silver",
    dot: "bg-silver-500",
  },
  {
    id: "silver_to_gold",
    label: "Load",
    sub: "Gold",
    tone: "gold",
    dot: "bg-gold-500",
  },
  {
    id: "predictive_analysis",
    label: "Analyze",
    sub: "Predict",
    tone: "lake",
    dot: "bg-lake-500",
  },
  {
    id: "generate_dashboard_spec",
    label: "Dashboard",
    sub: "Auto Spec",
    tone: "lake",
    dot: "bg-lake-600",
  },
];

const UserUpload = () => {
  const navigate = useNavigate();
  const fileInputRef = useRef(null);
  const [isDragging, setIsDragging] = useState(false);
  const [uploading, setUploading] = useState(false);
  const [uploadProgress, setUploadProgress] = useState(0);
  const [uploadStatus, setUploadStatus] = useState("");
  const [uploadError, setUploadError] = useState("");
  const [history, setHistory] = useState([]);
  const [historyLoading, setHistoryLoading] = useState(false);
  const [activePipeline, setActivePipeline] = useState(null);
  const [dashboardUrl, setDashboardUrl] = useState(defaultSupersetUrl);
  const [dashboardAllUrl, setDashboardAllUrl] = useState(defaultSupersetUrl);
  const [dashboardFileUrl, setDashboardFileUrl] = useState(defaultSupersetUrl);
  const [dashboardScope, setDashboardScope] = useState("file");
  const [selectedUploadId, setSelectedUploadId] = useState(null);
  const [selectedDashboardItem, setSelectedDashboardItem] = useState(null);
  const [selectedQuarter, setSelectedQuarter] = useState("");
  const [selectedYear, setSelectedYear] = useState("");
  const [forceReprocess, setForceReprocess] = useState(false);
  const [inputMode, setInputMode] = useState("upload");
  const [sourceUrl, setSourceUrl] = useState("");
  const [urlManifest, setUrlManifest] = useState(null);
  const [urlBusy, setUrlBusy] = useState(false);
  const pollingRef = useRef(null);
  const selectedUploadRef = useRef(null);

  const showDashboard = useCallback((item, scope = "file") => {
    if (!item?.dashboard_key && !item?.dashboard_url) return;
    const allUrl = item.dashboard_all_url ||
      `${SUPERSET_BASE_URL}/superset/dashboard/${item.dashboard_key}/?standalone=3`;
    const fileUrl = item.dashboard_url || allUrl;
    selectedUploadRef.current = item.upload_id || item.id || null;
    setSelectedUploadId(selectedUploadRef.current);
    setSelectedDashboardItem(item);
    if (item.filter_options) {
      setSelectedQuarter("");
      setSelectedYear("");
    }
    setDashboardAllUrl(allUrl);
    setDashboardFileUrl(fileUrl);
    setDashboardScope(scope);
    setDashboardUrl(scope === "file" ? fileUrl : allUrl);
  }, []);

  const completedDashboards = useMemo(() => {
    const seen = new Set();
    return history.filter((item) => {
      if (!item.dashboard_url || !["success", "already_processed"].includes(item.pipeline_status)) return false;
      const identity = item.source_file_id || item.id;
      if (seen.has(identity)) return false;
      seen.add(identity);
      return true;
    });
  }, [history]);

  const periodValues = useMemo(() => {
    const options = selectedDashboardItem?.filter_options || {};
    return options.quy_danh_gia || options.thoi_gian_kpi || [];
  }, [selectedDashboardItem]);

  const periodFilterField = selectedDashboardItem?.filter_options?.quy_danh_gia
    ? "quy_danh_gia"
    : selectedDashboardItem?.filter_options?.thoi_gian_kpi
      ? "thoi_gian_kpi"
      : null;

  const quarterOptions = useMemo(() => [...new Set(
    periodValues.map((value) => String(value).match(/Q([1-4])/i)?.[1]).filter(Boolean),
  )].sort(), [periodValues]);

  const yearOptions = useMemo(() => [...new Set(
    periodValues.map((value) => String(value).match(/(?:19|20)\d{2}/)?.[0]).filter(Boolean),
  )].sort().reverse(), [periodValues]);

  const fetchHistory = useCallback(async (preferredUploadId = null) => {
    setHistoryLoading(true);
    try {
      const res = await axios.get(`${API_URL}/upload/history`, {
        headers: authHeader(),
      });
      const hist = res.data || [];
      setHistory(hist);
      const targetId = preferredUploadId || selectedUploadRef.current;
      const selected = hist.find((item) => item.id === targetId && item.dashboard_url) ||
        hist.find((item) => item.dashboard_url);
      if (selected) showDashboard(selected, "file");

      if (
        hist.length > 0 &&
        ["running", "queued", "pending"].includes(hist[0].pipeline_status)
      ) {
        if (!pollingRef.current && hist[0].dag_run_id) {
          pollPipelineStatus(hist[0].dag_run_id);
        }
      }
    } catch {
      /* silence */
    } finally {
      setHistoryLoading(false);
    }
  }, [showDashboard]);

  useEffect(() => {
    const baseUrl = dashboardScope === "file" ? dashboardFileUrl : dashboardAllUrl;
    setDashboardUrl(dashboardUrlWithPeriod(
      baseUrl, periodFilterField, periodValues, selectedQuarter, selectedYear,
    ));
  }, [dashboardScope, dashboardAllUrl, dashboardFileUrl, periodFilterField, periodValues, selectedQuarter, selectedYear]);

  useEffect(() => {
    fetchHistory();
    return () => {
      if (pollingRef.current) clearInterval(pollingRef.current);
    };
  }, [fetchHistory]);

  const pollPipelineStatus = (dagRunId) => {
    if (!dagRunId) return;
    if (pollingRef.current) clearInterval(pollingRef.current);

    (async () => {
      try {
        const res = await axios.get(
          `${API_URL}/upload/pipeline-status/${dagRunId}`,
          { headers: authHeader() },
        );
        setActivePipeline(res.data);
        if (res.data.dashboard_url) showDashboard(res.data, "file");
      } catch {}
    })();

    pollingRef.current = setInterval(async () => {
      try {
        const res = await axios.get(
          `${API_URL}/upload/pipeline-status/${dagRunId}`,
          { headers: authHeader() },
        );
        const state = res.data.state;
        setActivePipeline(res.data);
        if (res.data.dashboard_url) showDashboard(res.data, "file");
        if (["success", "failed", "unreachable"].includes(state)) {
          clearInterval(pollingRef.current);
          fetchHistory(res.data.upload_id);
        }
      } catch {
        clearInterval(pollingRef.current);
      }
    }, 5000);
  };

  const handleLogout = () => {
    localStorage.removeItem("token");
    localStorage.removeItem("role");
    navigate("/login");
  };

  const processFile = async (file) => {
    if (!file) return;
    setUploadError("");
    setUploadStatus("");
    setUploading(true);
    setUploadProgress(10);

    const formData = new FormData();
    formData.append("file", file);
    formData.append("force_reprocess", String(forceReprocess));

    try {
      setUploadProgress(30);
      const res = await axios.post(`${API_URL}/upload/`, formData, {
        headers: {
          "Content-Type": "multipart/form-data",
          ...authHeader(),
        },
        onUploadProgress: (e) => {
          const pct = Math.round((e.loaded * 60) / e.total) + 30;
          setUploadProgress(Math.min(pct, 90));
        },
      });
      setUploadProgress(100);
      setUploadStatus(res.data.message);
      if (res.data.dashboard_url) showDashboard(res.data, "file");
      if (res.data.dag_run_id) {
        pollPipelineStatus(res.data.dag_run_id);
      }
      fetchHistory();
    } catch (err) {
      setUploadError(
        err.response?.data?.detail ||
          "Lỗi upload. Hãy kiểm tra kết nối server.",
      );
    } finally {
      setUploading(false);
      setTimeout(() => setUploadProgress(0), 1200);
    }
  };

  const onDragOver = (e) => {
    e.preventDefault();
    setIsDragging(true);
  };

  const scanSourceUrl = async () => {
    setUploadError("");
    setUploadStatus("");
    setUrlManifest(null);
    setUrlBusy(true);
    try {
      const res = await axios.post(`${API_URL}/imports/url/scan`, { url: sourceUrl }, { headers: authHeader() });
      setUrlManifest(res.data);
    } catch (err) {
      setUploadError(err.response?.data?.detail || "Không thể quét URL nguồn.");
    } finally {
      setUrlBusy(false);
    }
  };

  const importSourceUrl = async () => {
    setUploadError("");
    setUrlBusy(true);
    try {
      const res = await axios.post(`${API_URL}/imports/url`, { url: sourceUrl }, { headers: authHeader() });
      setUploadStatus(res.data.message || "Đã tạo tác vụ nhập dữ liệu từ URL.");
      setUrlManifest(null);
      if (res.data.dag_run_id) pollPipelineStatus(res.data.dag_run_id);
      fetchHistory(res.data.upload_id);
    } catch (err) {
      setUploadError(err.response?.data?.detail || "Không thể nhập dữ liệu từ URL.");
    } finally {
      setUrlBusy(false);
    }
  };
  const onDragLeave = (e) => {
    e.preventDefault();
    setIsDragging(false);
  };
  const onDrop = (e) => {
    e.preventDefault();
    setIsDragging(false);
    if (e.dataTransfer.files.length > 0) processFile(e.dataTransfer.files[0]);
  };

  const getStatus = (item) =>
    STATUS_CONFIG[item.pipeline_status] || {
      label: item.pipeline_status,
      tone: "ink",
    };

  return (
    <div className="min-h-screen bg-slate-50 font-sans flex flex-col">
      <header className="bg-white border-b border-slate-200 px-4 sm:px-6 md:px-8 py-3.5 flex justify-between items-center sticky top-0 z-50 shadow-sm">
        <div className="flex items-center gap-3 min-w-0">
          <img
            src="/CUSC Logo Series.png"
            alt="CUSC Logo"
            className="h-10 w-auto object-contain shrink-0"
          />
          <div className="min-w-0">
            <h1 className="text-sm sm:text-base md:text-lg font-bold text-slate-900 leading-tight tracking-tight truncate">
              CUSC ANALYSIS PLATFORM
            </h1>
            <p className="text-[10px] sm:text-[11px] md:text-xs text-slate-500 font-medium truncate">
              Trung tâm Công nghệ Thông tin - Đại học Cần Thơ
            </p>
          </div>
        </div>
        <button
          onClick={handleLogout}
          className="flex shrink-0 items-center gap-2 px-3 sm:px-4 py-2 bg-ink-900 hover:bg-rose-600 text-white rounded-lg text-xs sm:text-sm font-semibold transition"
        >
          <Icon name="logOut" className="w-4 h-4" />
          Đăng xuất
        </button>
      </header>

      <main className="flex-1 w-full max-w-[1480px] mx-auto p-4 md:p-6 lg:p-8 space-y-7 lg:space-y-8">
        {/* ROW 1 — Upload + History */}
        <section className="grid grid-cols-1 xl:grid-cols-12 items-stretch gap-5 lg:gap-6 xl:h-[430px] 2xl:h-[450px]">
          {/* 1. Upload Card */}
          <Card className="xl:col-span-5 h-full p-5 sm:p-6 flex flex-col">
            <div className="mb-3 shrink-0">
              <p className="font-data text-[10px] uppercase tracking-[0.14em] text-lake-600 font-semibold mb-1">
                Bước 1
              </p>
              <h2 className="text-lg font-bold text-ink-900">
                Tải lên Dữ liệu
              </h2>
              <p className="text-xs text-ink-400 mt-1">
                Hệ thống sẽ tự động đưa vào Bronze Zone và kích hoạt Pipeline
              </p>
            </div>

            <div className="mb-4 grid grid-cols-2 rounded-xl bg-ink-50 p-1 text-xs font-semibold">
              <button type="button" onClick={() => setInputMode("upload")}
                className={`rounded-lg px-3 py-2 transition ${inputMode === "upload" ? "bg-white text-cobalt-700 shadow-sm" : "text-ink-500"}`}>
                Upload file
              </button>
              <button type="button" onClick={() => setInputMode("url")}
                className={`rounded-lg px-3 py-2 transition ${inputMode === "url" ? "bg-white text-cobalt-700 shadow-sm" : "text-ink-500"}`}>
                Import từ URL
              </button>
            </div>

            {inputMode === "url" ? (
              <div className="flex-1 rounded-[22px] border border-ink-100 bg-ink-50/40 p-4">
                <label className="block text-xs font-semibold text-ink-700">
                  Source URL
                  <input type="url" value={sourceUrl} onChange={(event) => { setSourceUrl(event.target.value); setUrlManifest(null); }}
                    placeholder="https://example.com/data/report.pdf"
                    className="mt-2 w-full rounded-xl border border-ink-200 bg-white px-3 py-2.5 text-sm font-normal outline-none focus:border-cobalt-400 focus:ring-2 focus:ring-cobalt-100" />
                </label>
                <p className="mt-2 text-[11px] text-ink-400">MVP hỗ trợ file HTTP/HTTPS trực tiếp: PDF, DOCX, CSV, XLSX, JSON.</p>
                {!urlManifest ? (
                  <button type="button" disabled={!sourceUrl || urlBusy} onClick={scanSourceUrl}
                    className="mt-4 w-full rounded-xl bg-cobalt-600 px-4 py-2.5 text-xs font-semibold text-white disabled:opacity-50">
                    {urlBusy ? "Đang quét..." : "Scan"}
                  </button>
                ) : (
                  <div className="mt-4 rounded-xl border border-ink-100 bg-white p-3">
                    <p className="text-xs font-semibold text-ink-800">Tìm thấy {urlManifest.discovered_count} file · Có thể import {urlManifest.accepted_count}</p>
                    {urlManifest.files.map((file) => (
                      <div key={file.source_url} className="mt-2 flex items-center justify-between gap-3 text-xs">
                        <span className="truncate text-ink-700">{file.supported ? "✓" : "✕"} {file.name}</span>
                        <span className="shrink-0 text-ink-400">{file.size ? `${(file.size / 1024 / 1024).toFixed(1)} MB` : "—"}</span>
                      </div>
                    ))}
                    <button type="button" disabled={!urlManifest.accepted_count || urlBusy} onClick={importSourceUrl}
                      className="mt-3 w-full rounded-xl bg-cobalt-600 px-4 py-2.5 text-xs font-semibold text-white disabled:opacity-50">
                      {urlBusy ? "Đang import..." : `Import ${urlManifest.accepted_count} file`}
                    </button>
                  </div>
                )}
              </div>
            ) : (
            <>

            <input
              type="file"
              ref={fileInputRef}
              onChange={(e) => processFile(e.target.files[0])}
              accept=".pdf,.docx"
              className="hidden"
            />

            <div
              onClick={() => !uploading && fileInputRef.current.click()}
              onDragOver={onDragOver}
              onDragLeave={onDragLeave}
              onDrop={onDrop}
              className={`relative min-h-[190px] flex-1 overflow-hidden rounded-[22px] border-2 border-dashed px-5 py-6 text-center transition-all duration-300 flex flex-col items-center justify-center group ${
                uploading
                  ? "cursor-wait opacity-90 bg-ink-50 border-ink-200"
                  : "cursor-pointer border-cobalt-200 bg-ink-50/40 hover:border-cobalt-300 hover:bg-cobalt-50/40"
              } ${isDragging ? "border-cobalt-500 bg-cobalt-50 scale-[1.01]" : ""}`}
            >
              <div
                className={`w-12 h-12 mb-3 rounded-2xl flex items-center justify-center transition-all duration-300 ${
                  isDragging
                    ? "bg-cobalt-600 text-white scale-110"
                    : "bg-cobalt-50 text-cobalt-600 group-hover:scale-105"
                }`}
              >
                <Icon
                  name={uploading ? "clock" : "uploadCloud"}
                  className="w-5 h-5"
                />
              </div>
              <p className="text-sm font-semibold text-ink-900">
                {uploading
                  ? "Đang tải lên và xử lý..."
                  : "Kéo thả file hoặc bấm để chọn"}
              </p>
              <p className="mt-1 text-[11px] text-ink-400 font-data">
                Hỗ trợ định dạng: PDF, DOCX
              </p>
              {!uploading && (
                <span className="mt-4 inline-flex h-9 items-center justify-center rounded-control bg-cobalt-600 px-4 text-xs font-semibold text-white shadow-sm transition group-hover:bg-cobalt-700">
                  <span className="mr-1.5 text-base leading-none">+</span>
                  Chọn tệp từ máy tính
                </span>
              )}

              {uploading && uploadProgress > 0 && (
                <div
                  className="absolute bottom-0 left-0 h-1.5 bg-lake-500 transition-all duration-300"
                  style={{ width: `${uploadProgress}%` }}
                />
              )}
            </div>

            <label className="mt-3 flex items-center gap-2.5 text-xs text-ink-700 cursor-pointer select-none">
              <input
                type="checkbox"
                checked={forceReprocess}
                onChange={(e) => setForceReprocess(e.target.checked)}
                disabled={uploading}
                className="h-4 w-4 rounded border-ink-300 text-cobalt-600 focus:ring-cobalt-500"
              />
              <span>
                <span className="font-semibold">Chạy lại để kiểm thử</span>
                <span className="ml-1 text-ink-400">(bỏ qua kiểm tra file đã xử lý)</span>
              </span>
            </label>
            </>
            )}

            {uploadStatus && (
              <div className="mt-4 p-3 bg-emerald-50 border border-emerald-200 text-emerald-700 rounded-xl text-sm flex items-start gap-2.5">
                <Icon name="checkCircle" className="w-4 h-4 mt-0.5 shrink-0" />
                <span className="font-medium">{uploadStatus}</span>
              </div>
            )}
            {uploadError && (
              <div className="mt-4 p-3 bg-rose-50 border border-rose-200 text-rose-600 rounded-xl text-sm flex items-start gap-2.5">
                <Icon
                  name="alertTriangle"
                  className="w-4 h-4 mt-0.5 shrink-0"
                />
                <span className="font-medium">{uploadError}</span>
              </div>
            )}
          </Card>

          {/* 2. Upload History */}
          <Card className="xl:col-span-7 h-full min-h-[360px] xl:min-h-0 overflow-hidden flex flex-col">
            <div className="flex items-center justify-between gap-4 px-5 sm:px-6 py-3.5 border-b border-ink-100 bg-white shrink-0">
              <div className="min-w-0">
                <h3 className="font-bold text-ink-900 text-base">
                  Lịch sử tải lên
                </h3>
                <p className="text-[11px] text-ink-400 mt-0.5">
                  Tự động đồng bộ trạng thái Pipeline mỗi 5 giây
                </p>
              </div>
              <button
                onClick={() => fetchHistory()}
                className="flex shrink-0 items-center gap-1.5 px-3 py-1.5 text-xs font-semibold text-lake-700 bg-lake-50 hover:bg-lake-100 rounded-lg transition"
                disabled={historyLoading}
              >
                <Icon
                  name="refresh"
                  className={`w-3.5 h-3.5 ${historyLoading ? "animate-spin" : ""}`}
                />
                {historyLoading ? "Đang tải..." : "Làm mới"}
              </button>
            </div>

            <div className="min-h-0 flex-1 overflow-y-auto bg-[#FAFBFD] p-3">
              {history.length === 0 ? (
                <div className="h-full flex flex-col items-center justify-center text-ink-300">
                  <Icon name="inbox" className="w-9 h-9 mb-3 opacity-60" />
                  <p className="text-sm font-medium text-ink-400 text-center">
                    Chưa có dữ liệu nào được tải lên hệ thống.
                  </p>
                </div>
              ) : (
                <div className="space-y-2">
                  {history.map((item, i) => {
                    const st = getStatus(item);
                    return (
                      <div
                        key={item.id || i}
                        role={item.dashboard_url ? "button" : undefined}
                        tabIndex={item.dashboard_url ? 0 : undefined}
                        onClick={() => item.dashboard_url && showDashboard(item, "file")}
                        onKeyDown={(event) => {
                          if (item.dashboard_url && (event.key === "Enter" || event.key === " ")) {
                            event.preventDefault();
                            showDashboard(item, "file");
                          }
                        }}
                        className={`bg-white border rounded-xl p-2.5 transition-all flex flex-col gap-2 ${
                          selectedUploadId === item.id
                            ? "border-lake-400 shadow-sm ring-2 ring-lake-100"
                            : "border-ink-100 hover:border-lake-200 hover:shadow-sm"
                        } ${item.dashboard_url ? "cursor-pointer" : ""}`}
                      >
                        <div className="flex items-center justify-between gap-4">
                          <div className="flex items-center gap-3 min-w-0">
                            <div className="w-9 h-9 rounded-lg bg-lake-50 text-lake-600 border border-lake-100 flex items-center justify-center shrink-0">
                              <Icon name="file" className="w-4 h-4" />
                            </div>
                            <div className="min-w-0">
                              <h4
                                className="font-semibold text-ink-800 text-sm truncate"
                                title={item.filename}
                              >
                                {item.filename}
                              </h4>
                              <div className="text-[11px] text-ink-400 mt-1 flex items-center gap-2 truncate font-data">
                                <span className="font-medium text-ink-500">
                                  {item.username}
                                </span>
                                <span className="text-ink-200">•</span>
                                <span title={item.dag_run_id}>
                                  {item.dag_run_id?.slice(0, 12)}...
                                </span>
                              </div>
                            </div>
                          </div>

                          <div className="flex flex-col items-end shrink-0 gap-1.5">
                            <Badge tone={st.tone}>{st.label}</Badge>
                            {item.dashboard_url && (
                              <span className="text-[10px] font-semibold text-lake-600">
                                {selectedUploadId === item.id ? "Đang hiển thị" : "Xem dashboard"}
                              </span>
                            )}
                            <span className="text-[10px] text-ink-300 font-data">
                              {item.uploaded_at
                                ? new Date(item.uploaded_at + "Z").toLocaleString(
                                    "vi-VN",
                                  )
                                : "—"}
                            </span>
                          </div>
                        </div>
                        {item.metadata_info?.error_message && (
                          <div className="bg-rose-50 border border-rose-100 rounded-lg p-2.5 text-xs text-rose-700 flex items-start gap-2">
                            <Icon name="alertTriangle" className="w-4 h-4 shrink-0 mt-0.5" />
                            <span className="font-medium line-clamp-2" title={item.metadata_info.error_message}>{item.metadata_info.error_message}</span>
                          </div>
                        )}
                      </div>
                    );
                  })}
                </div>
              )}
            </div>
          </Card>
        </section>

        {/* ROW 2 — Pipeline Status */}
        {activePipeline && (
          <Card className="p-6 sm:p-7">
            <div className="flex flex-col gap-3 sm:flex-row sm:items-start sm:justify-between mb-6">
              <div>
                <p className="font-data text-[10px] uppercase tracking-[0.14em] text-lake-600 font-semibold mb-1">
                  Bước 2
                </p>
                <h3 className="text-base font-bold text-ink-900">
                  Tiến trình Pipeline
                </h3>
                <p className="text-xs text-ink-400 mt-0.5">
                  Airflow Orchestration
                </p>
              </div>
              {activePipeline.dag_run_id && (
                <span
                  className="self-start text-[10px] font-data px-2 py-1 bg-ink-50 text-ink-500 rounded border border-ink-100"
                  title={activePipeline.dag_run_id}
                >
                  ID: {activePipeline.dag_run_id.slice(0, 8)}...
                </span>
              )}
            </div>

            <div className="grid grid-cols-1 md:grid-cols-2 xl:grid-cols-4 gap-4 xl:gap-5">
              {PIPELINE_TASKS.map((pt) => {
                const t = activePipeline.tasks?.find(
                  (x) => x.task_id === pt.id,
                );
                const state = t?.state || "pending";

                let dotClass = "bg-ink-200 border-ink-100";
                let stateText = "Đang đợi";
                let icon = "clock";
                let textColor = "text-ink-400";
                let cardBorder = "border-ink-100";
                let cardBg = "";

                if (state === "success") {
                  dotClass = `${pt.dot} border-white shadow-[0_0_0_3px_rgba(16,185,129,0.15)]`;
                  stateText = "Thành công";
                  icon = "checkCircle";
                  textColor = "text-emerald-700";
                  cardBorder = "border-emerald-100";
                } else if (state === "running") {
                  dotClass = `${pt.dot} border-white animate-pulse shadow-[0_0_0_3px_rgba(15,151,168,0.2)]`;
                  stateText = "Đang xử lý...";
                  icon = "activity";
                  textColor = "text-lake-700";
                  cardBorder = "border-lake-200";
                  cardBg = "bg-lake-50/50";
                } else if (state === "failed") {
                  dotClass =
                    "bg-rose-500 border-white shadow-[0_0_0_3px_rgba(244,63,94,0.15)]";
                  stateText = "Lỗi";
                  icon = "alertTriangle";
                  textColor = "text-rose-700";
                  cardBorder = "border-rose-200";
                }

                return (
                  <div
                    key={pt.id}
                    className={`relative rounded-xl p-4 xl:p-5 border ${cardBorder} ${cardBg} transition-all duration-300`}
                  >
                    <div className="flex items-start justify-between gap-3">
                      <div className="flex min-w-0 items-start gap-3">
                        <span
                          className={`mt-1 w-3 h-3 rounded-full border-2 shrink-0 ${dotClass}`}
                        />
                        <div className="min-w-0">
                          <p
                            className={`font-semibold text-sm ${state === "pending" ? "text-ink-400" : "text-ink-800"}`}
                          >
                            {pt.label}{" "}
                            <span className="text-ink-300 font-data text-[11px] font-normal">
                              · {pt.sub}
                            </span>
                          </p>
                          <p
                            className={`text-[11px] font-data font-medium mt-1 ${textColor}`}
                          >
                            {stateText}
                          </p>
                        </div>
                      </div>
                      <Icon
                        name={icon}
                        className={`w-4 h-4 shrink-0 ${textColor}`}
                      />
                    </div>
                  </div>
                );
              })}
            </div>

            {activePipeline.error_message && (
              <div className="mt-5 p-4 bg-rose-50 border border-rose-200 rounded-xl flex items-start gap-3 text-rose-800 text-sm">
                <Icon name="alertTriangle" className="w-5 h-5 shrink-0 mt-0.5 text-rose-600" />
                <div>
                  <p className="font-bold mb-1">Lỗi Pipeline:</p>
                  <p className="font-medium whitespace-pre-wrap">{activePipeline.error_message}</p>
                </div>
              </div>
            )}
          </Card>
        )}

        {/* ROW 3 — Superset Analytics */}
        <Card className="overflow-hidden flex flex-col">
          <div className="px-5 sm:px-6 py-4 border-b border-ink-100 bg-white flex flex-col gap-3 sm:flex-row sm:justify-between sm:items-center shrink-0">
            <div>
              <p className="font-data text-[10px] uppercase tracking-[0.14em] text-gold-500 font-semibold mb-1">
                Bước 3
              </p>
              <h3 className="text-base font-bold text-ink-900">
                Báo cáo Phân tích
              </h3>
              <p className="text-[11px] text-ink-400 mt-0.5 font-data">
                Gold Layer · Apache Superset
              </p>
            </div>
            <a
              href={dashboardUrl}
              target="_blank"
              rel="noreferrer"
              className="self-start sm:self-auto text-xs text-lake-700 hover:text-lake-800 bg-lake-50 hover:bg-lake-100 px-3 py-1.5 rounded-lg transition font-semibold flex items-center gap-1.5"
            >
              Mở tab mới
              <Icon name="externalLink" className="w-3.5 h-3.5" />
            </a>
            <div className="flex items-center gap-1 rounded-lg bg-ink-50 p-1 text-xs font-semibold">
              <button
                type="button"
                onClick={() => setDashboardScope("all")}
                className={`rounded-md px-3 py-1.5 transition ${dashboardScope === "all" ? "bg-white text-lake-700 shadow-sm" : "text-ink-500"}`}
              >
                Tổng hợp
              </button>
              <button
                type="button"
                onClick={() => setDashboardScope("file")}
                className={`rounded-md px-3 py-1.5 transition ${dashboardScope === "file" ? "bg-white text-lake-700 shadow-sm" : "text-ink-500"}`}
              >
                File mới nhất
              </button>
            </div>
          </div>
          <div className="border-b border-ink-100 bg-white px-5 sm:px-6 py-3">
            <div className="flex max-w-3xl flex-col gap-3">
              <label className="block text-xs font-semibold text-ink-600">
                File đã hoàn thành
                <select
                  value={selectedUploadId || ""}
                  onChange={(event) => {
                    const item = completedDashboards.find((entry) => String(entry.id) === event.target.value);
                    if (item) showDashboard(item, "file");
                  }}
                  className="mt-1.5 w-full rounded-lg border border-ink-200 bg-white px-3 py-2 text-sm font-normal text-ink-800 outline-none focus:border-lake-400 focus:ring-2 focus:ring-lake-100"
                >
                  {completedDashboards.length === 0 && <option value="">Chưa có dashboard hoàn thành</option>}
                  {completedDashboards.map((item) => (
                    <option key={item.id} value={item.id}>
                      {item.filename} · {new Date(item.uploaded_at + "Z").toLocaleString("vi-VN")}
                    </option>
                  ))}
                </select>
              </label>
              <label className="block text-xs font-semibold text-ink-600">
                Quý
                <select
                  value={selectedQuarter}
                  onChange={(event) => setSelectedQuarter(event.target.value)}
                  disabled={!quarterOptions.length}
                  className="mt-1.5 w-full rounded-lg border border-ink-200 bg-white px-3 py-2 text-sm font-normal text-ink-800 outline-none disabled:bg-ink-50 disabled:text-ink-300 focus:border-lake-400 focus:ring-2 focus:ring-lake-100"
                >
                  <option value="">Tất cả quý</option>
                  {quarterOptions.map((quarter) => <option key={quarter} value={quarter}>Quý {quarter}</option>)}
                </select>
              </label>
              <label className="block text-xs font-semibold text-ink-600">
                Năm
                <select
                  value={selectedYear}
                  onChange={(event) => setSelectedYear(event.target.value)}
                  disabled={!yearOptions.length}
                  className="mt-1.5 w-full rounded-lg border border-ink-200 bg-white px-3 py-2 text-sm font-normal text-ink-800 outline-none disabled:bg-ink-50 disabled:text-ink-300 focus:border-lake-400 focus:ring-2 focus:ring-lake-100"
                >
                  <option value="">Tất cả năm</option>
                  {yearOptions.map((year) => <option key={year} value={year}>{year}</option>)}
                </select>
              </label>
            </div>
          </div>
          <div className="bg-[#FAFBFD] relative p-2 sm:p-3">
            <iframe
              src={dashboardUrl}
              title="Superset Chart"
              className="w-full h-[560px] sm:h-[620px] lg:h-[720px] xl:h-[820px] border border-ink-100 bg-white rounded-xl shadow-inner"
            ></iframe>
          </div>
        </Card>
      </main>
    </div>
  );
};

export default UserUpload;
