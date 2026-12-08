import { useState } from "react";
import axios from "axios";
import { ArrowDownToLine, BookOpen, Check, CircleAlert, Clock3, FileSpreadsheet, GraduationCap, LoaderCircle } from "lucide-react";
import UserTopNavigation from "../components/UserTopNavigation";

const API_URL = "/api";
const reports = {
  "course-results": {
    title: "Kết quả học phần",
    description: "Tổng và trung bình điểm thang 4 theo năm học, học kỳ và học phần.",
    icon: BookOpen,
    filename: "ket-qua-hoc-phan.xlsx",
    fields: [["nam_hoc", "Năm học"], ["hoc_ky", "Học kỳ"], ["ma_hoc_phan", "Mã học phần"]],
  },
  "student-composition": {
    title: "Cơ cấu sinh viên",
    description: "Số bản ghi và số mã sinh viên theo ngành và khóa.",
    icon: GraduationCap,
    filename: "co-cau-sinh-vien.xlsx",
    fields: [["ma_nganh", "Mã ngành"], ["ma_khoa", "Mã khóa"]],
  },
};

const timingLabels = [
  ["query", "Truy vấn"],
  ["excel", "Tạo Excel"],
  ["total", "Tổng thời gian máy chủ"],
];

const formatTime = (ms) => ms == null
  ? "—"
  : ms >= 1000 ? `${(ms / 1000).toFixed(2)} s` : `${ms.toFixed(2)} ms`;

export default function StudentReports() {
  const [selected, setSelected] = useState("course-results");
  const [pending, setPending] = useState(false);
  const [error, setError] = useState("");
  const [timings, setTimings] = useState(null);
  const report = reports[selected];

  async function exportExcel(event) {
    event.preventDefault();
    const filters = new URLSearchParams(new FormData(event.currentTarget));
    setPending(true);
    setError("");
    setTimings(null);
    const started = performance.now();
    try {
      const response = await axios.get(`${API_URL}/reports/${selected}.xlsx`, {
        params: filters,
        headers: { Authorization: `Bearer ${localStorage.getItem("token")}` },
        responseType: "blob",
      });
      const download = performance.now() - started;
      const server = Object.fromEntries(
        [...(response.headers["server-timing"] || "").matchAll(/(query|excel|total);dur=([\d.]+)/g)]
          .map(([, name, ms]) => [name, Number(ms)]),
      );
      const url = URL.createObjectURL(response.data);
      const link = document.createElement("a");
      link.href = url;
      link.download = report.filename;
      link.click();
      setTimeout(() => URL.revokeObjectURL(url), 1000);
      setTimings({ ...server, download });
    } catch (cause) {
      let detail;
      if (cause.response?.data instanceof Blob) {
        detail = await cause.response.data.text().then(JSON.parse).catch(() => null);
      }
      setError(typeof detail?.detail === "string" ? detail.detail : "Không thể xuất báo cáo.");
    } finally {
      setPending(false);
    }
  }

  return (
    <div className="min-h-screen bg-[#f2f5fa] text-[#13243e]">
      <UserTopNavigation />
      <main className="mx-auto max-w-6xl px-4 pb-16 pt-7 sm:px-8 sm:pt-10">
        <header className="relative overflow-hidden rounded-2xl bg-[#102745] px-6 py-7 text-white sm:px-9 sm:py-9">
          <div aria-hidden="true" className="pointer-events-none absolute inset-y-0 right-0 w-1/2 bg-[radial-gradient(ellipse_at_right,#265384,transparent_72%)]" />
          <div className="relative flex items-center gap-4 sm:gap-5">
            <span className="grid h-12 w-12 shrink-0 place-items-center rounded-xl bg-white/10 text-blue-100 ring-1 ring-white/20 sm:h-14 sm:w-14">
              <FileSpreadsheet size={26} aria-hidden="true" />
            </span>
            <div>
              <h1 className="text-2xl font-bold tracking-tight sm:text-3xl">Xuất báo cáo</h1>
              <p className="mt-1 text-sm text-blue-100 sm:text-base">Tải số liệu đã tổng hợp từ Gold dưới dạng Excel.</p>
            </div>
          </div>
        </header>

        <div className="mt-5 grid items-start gap-5 lg:grid-cols-[minmax(0,1fr)_19rem]">
          <section className="min-w-0 rounded-2xl border border-[#dbe3ee] bg-white">
            <fieldset disabled={pending} className="min-w-0 border-b border-slate-100 px-5 pb-5 pt-5 sm:px-7 sm:pt-6">
              <legend className="sr-only">Loại báo cáo</legend>
              <h2 aria-hidden="true" className="text-base font-bold">Loại báo cáo</h2>
              <div className="mt-3 grid gap-3 sm:grid-cols-2">
                {Object.entries(reports).map(([key, item]) => (
                  <label key={key} className="relative cursor-pointer has-disabled:cursor-wait">
                    <input type="radio" name="report-type" value={key} checked={selected === key} className="peer sr-only"
                      onChange={() => {
                        setSelected(key);
                        setError("");
                        setTimings(null);
                      }} />
                    <span className="flex h-full gap-3 rounded-xl border border-slate-200 px-3.5 py-3.5 transition-colors hover:border-blue-300 peer-checked:border-blue-500 peer-checked:bg-blue-50/70 peer-focus-visible:ring-2 peer-focus-visible:ring-blue-600 peer-focus-visible:ring-offset-2">
                      <span className="grid size-9 shrink-0 place-items-center rounded-lg bg-blue-100 text-blue-800">
                        <item.icon size={18} aria-hidden="true" />
                      </span>
                      <span>
                        <span className="block text-sm font-semibold">{item.title}</span>
                        <span className="mt-1 block text-xs leading-relaxed text-slate-600">{item.description}</span>
                      </span>
                    </span>
                  </label>
                ))}
              </div>
            </fieldset>

            <form key={selected} onSubmit={exportExcel}>
              <div className="px-5 py-5 sm:px-7 sm:py-6">
                <h2 className="text-base font-bold">Bộ lọc</h2>
                <p className="mt-1 text-sm text-slate-600">Để trống để xuất toàn bộ dữ liệu.</p>
                <div className={`mt-4 grid min-w-0 gap-4 ${report.fields.length === 3 ? "sm:grid-cols-3" : "sm:grid-cols-2"}`}>
                  {report.fields.map(([name, label]) => (
                    <label key={name} className="grid min-w-0 gap-1.5 text-sm font-medium">
                      {label}
                      <input name={name} maxLength={100} disabled={pending} placeholder="Tất cả"
                        className="h-11 w-full min-w-0 rounded-lg border border-slate-300 bg-white px-3 text-sm outline-none placeholder:text-slate-500 focus:border-blue-600 focus:ring-2 focus:ring-blue-100 disabled:bg-slate-50" />
                    </label>
                  ))}
                </div>
                {error && (
                  <p role="alert" className="mt-4 flex gap-2 rounded-lg bg-red-50 p-3 text-sm text-red-800">
                    <CircleAlert size={17} className="mt-0.5 shrink-0" aria-hidden="true" />{error}
                  </p>
                )}
              </div>
              <div className="flex flex-wrap items-center justify-between gap-3 rounded-b-2xl border-t border-slate-100 bg-slate-50/80 px-5 py-4 sm:px-7">
                <span className="flex items-center gap-2 text-sm text-slate-600">
                  <FileSpreadsheet size={16} aria-hidden="true" /> Excel (.xlsx)
                </span>
                <button type="submit" disabled={pending}
                  className="inline-flex min-h-11 w-full items-center justify-center gap-2 rounded-lg bg-blue-700 px-5 text-sm font-semibold text-white transition-colors hover:bg-blue-800 focus-visible:outline-2 focus-visible:outline-offset-2 focus-visible:outline-blue-700 disabled:opacity-65 sm:w-auto">
                  {pending ? <LoaderCircle size={17} className="animate-spin" aria-hidden="true" /> : <ArrowDownToLine size={17} aria-hidden="true" />}
                  {pending ? "Đang xuất…" : "Xuất Excel"}
                </button>
              </div>
            </form>
          </section>

          <aside className="rounded-2xl border border-[#dbe3ee] bg-white p-5 sm:p-6" aria-labelledby="export-timing">
            <h2 id="export-timing" className="flex items-center gap-2 text-base font-bold">
              <Clock3 size={18} className="text-blue-700" aria-hidden="true" /> Thời gian xuất
            </h2>
            <div aria-live="polite">
              {timings ? (
                <>
                  <div className="mt-4 rounded-xl bg-blue-50 px-4 py-3">
                    <p className="flex items-center gap-1.5 text-xs font-semibold text-blue-800">
                      <Check size={14} aria-hidden="true" /> Đã nhận file
                    </p>
                    <p className="mt-1 text-2xl font-bold tabular-nums">{formatTime(timings.download)}</p>
                  </div>
                  <dl className="mt-4 divide-y divide-slate-100">
                    {timingLabels.map(([key, label]) => (
                      <div key={key} className="flex items-center justify-between gap-2 py-2.5 text-sm">
                        <dt className="text-slate-600">{label}</dt>
                        <dd className="shrink-0 font-semibold tabular-nums">{formatTime(timings[key])}</dd>
                      </div>
                    ))}
                  </dl>
                </>
              ) : (
                <p className="mt-3 text-sm leading-relaxed text-slate-600">
                  {pending ? "Đang truy vấn Gold và tạo file Excel." : "Thời gian sẽ hiện sau khi bạn tải báo cáo."}
                </p>
              )}
            </div>
          </aside>
        </div>
      </main>
    </div>
  );
}
