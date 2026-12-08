import { useState } from "react";
import axios from "axios";
import UserTopNavigation from "../components/UserTopNavigation";

const API_URL = "/api";
const reports = {
  "course-results": {
    title: "Kết quả học phần theo năm học và học kỳ",
    filename: "ket-qua-hoc-phan.xlsx",
    fields: [["nam_hoc", "Năm học"], ["hoc_ky", "Học kỳ"], ["ma_hoc_phan", "Mã học phần"]],
  },
  "student-composition": {
    title: "Cơ cấu sinh viên theo ngành và khóa",
    filename: "co-cau-sinh-vien.xlsx",
    fields: [["ma_nganh", "Mã ngành"], ["ma_khoa", "Mã khóa"]],
  },
};

const timingLabels = [
  ["query", "Truy vấn"],
  ["excel", "Tạo Excel"],
  ["total", "Tổng phía server"],
  ["download", "Từ lúc bấm đến khi nhận file"],
];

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
    <div className="min-h-screen bg-slate-50 text-slate-900">
      <UserTopNavigation />
      <main className="mx-auto max-w-3xl px-4 py-12">
        <section className="rounded-2xl border border-slate-200 bg-white p-6 sm:p-8">
          <h1 className="text-2xl font-bold">{report.title}</h1>
          <p className="mt-2 text-slate-600">Xuất số liệu đã được tổng hợp ở Gold.</p>
          <label className="mt-6 grid max-w-sm gap-1 text-sm font-medium">
            Loại báo cáo
            <select value={selected} disabled={pending} className="rounded-lg border border-slate-300 px-3 py-2.5"
              onChange={(event) => {
                setSelected(event.target.value);
                setError("");
                setTimings(null);
              }}>
              {Object.entries(reports).map(([key, item]) => <option key={key} value={key}>{item.title}</option>)}
            </select>
          </label>
          <form key={selected} onSubmit={exportExcel} className="mt-6 flex flex-wrap items-end gap-4">
            {report.fields.map(([name, label]) => (
              <label key={name} className="grid min-w-36 flex-1 gap-1 text-sm font-medium">
                {label}
                <input name={name} maxLength={100} className="rounded-lg border border-slate-300 px-3 py-2.5" />
              </label>
            ))}
            <button disabled={pending} className="rounded-lg bg-blue-700 px-4 py-2.5 font-semibold text-white disabled:opacity-60">
              {pending ? "Đang xuất…" : "Xuất Excel"}
            </button>
          </form>
          {error && <p role="alert" className="mt-5 text-red-700">{error}</p>}
          {timings && (
            <dl aria-live="polite" className="mt-6 grid grid-cols-[1fr_auto] gap-x-6 gap-y-2 border-t border-slate-200 pt-5">
              {timingLabels.map(([key, label]) => (
                <div key={key} className="contents">
                  <dt>{label}</dt>
                  <dd className="tabular-nums">{timings[key] == null ? "—" : `${timings[key].toFixed(2)} ms`}</dd>
                </div>
              ))}
            </dl>
          )}
        </section>
      </main>
    </div>
  );
}
