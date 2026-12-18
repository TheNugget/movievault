import { useEffect, useState } from "react";
import { useMutation, useQuery, useQueryClient } from "@tanstack/react-query";
import { apiGet, API_URL } from "../api";

type Dataset = {
  name: string;
  phase: string;
  last_activity: string | null;
  downloaded: boolean;
};

type ImportJob = {
  id: number;
  dataset_name: string;
  status: string;
  batch_size: number;
  records_processed: number;
  records_inserted: number;
  records_updated: number;
  records_skipped: number;
  records_failed: number;
  records_total: number | null;
  records_per_second: number | null;
  progress_percent: number | null;
  elapsed_seconds: number;
  current_line: number;
};

type DatasetSetting = { dataset_name: string; batch_size: number };

function formatDuration(seconds: number) {
  const hours = Math.floor(seconds / 3600);
  const minutes = Math.floor((seconds % 3600) / 60);
  const remainder = seconds % 60;
  return hours > 0
    ? `${hours}h ${minutes}m`
    : minutes > 0
      ? `${minutes}m ${remainder}s`
      : `${remainder}s`;
}

export default function ImportAdmin() {
  const queryClient = useQueryClient();
  const [batchSizes, setBatchSizes] = useState<Record<string, number>>({});
  const datasets = useQuery({
    queryKey: ["datasets"],
    queryFn: () => apiGet<{ data: Dataset[] }>("/imports/datasets"),
  });
  const settings = useQuery({
    queryKey: ["import-settings"],
    queryFn: () => apiGet<{ data: DatasetSetting[] }>("/imports/settings"),
  });
  const history = useQuery({
    queryKey: ["imports"],
    queryFn: () => apiGet<ImportJob[]>("/imports/jobs"),
    refetchInterval: (query) =>
      query.state.data?.some((job) => ["queued", "running", "cancelling"].includes(job.status))
        ? 2000
        : 15000,
  });
  useEffect(() => {
    if (settings.data) {
      setBatchSizes(Object.fromEntries(settings.data.data.map((setting) => [setting.dataset_name, setting.batch_size])));
    }
  }, [settings.data]);
  const start = useMutation({
    mutationFn: async (name: string) => {
      const response = await fetch(`${API_URL}/imports/datasets/${encodeURIComponent(name)}/import`, { method: "POST" });
      if (!response.ok) {
        const body: { detail?: unknown } = await response.json();
        throw new Error(typeof body.detail === "string" ? body.detail : `Unable to start import (${response.status})`);
      }
      return response.json();
    },
    onSuccess: () => {
      queryClient.invalidateQueries({ queryKey: ["imports"] });
      queryClient.invalidateQueries({ queryKey: ["datasets"] });
    },
  });
  const download = useMutation({
    mutationFn: async (name: string) => {
      const response = await fetch(`${API_URL}/imports/datasets/${encodeURIComponent(name)}/download`, {
        method: "POST",
      });
      if (!response.ok) {
        const body: { detail?: unknown } = await response.json();
        throw new Error(typeof body.detail === "string" ? body.detail : `Unable to download dataset (${response.status})`);
      }
      return response.json();
    },
    onSuccess: () => {
      queryClient.invalidateQueries({ queryKey: ["datasets"] });
    },
  });
  const updateBatchSize = useMutation({
    mutationFn: async ({ name, batchSize }: { name: string; batchSize: number }) => {
      const response = await fetch(`${API_URL}/imports/datasets/${encodeURIComponent(name)}/settings`, {
        method: "PUT",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ batch_size: batchSize }),
      });
      if (!response.ok) throw new Error("Unable to save batch size");
      return response.json();
    },
    onSuccess: () => queryClient.invalidateQueries({ queryKey: ["import-settings"] }),
  });
  const jobAction = useMutation({
    mutationFn: async ({ jobId, action }: { jobId: number; action: "cancel" | "resume" }) => {
      const response = await fetch(`${API_URL}/imports/jobs/${jobId}/${action}`, { method: "POST" });
      if (!response.ok) throw new Error(`Unable to ${action} import`);
      return response.json();
    },
    onSuccess: () => queryClient.invalidateQueries({ queryKey: ["imports"] }),
  });

  return (
    <section>
      <h1>Data Import</h1>
      {datasets.error && <div className="alert">Unable to load datasets. Check that the backend API is running.</div>}
      {settings.error && <div className="alert">Unable to load import settings.</div>}
      <p className="eyebrow">Batch size applies to new imports; resumed jobs keep their saved batch size.</p>
      <p className="eyebrow">Large batches use more memory and take longer to checkpoint or cancel; they may not be faster.</p>
      {download.isError && <div className="alert">{download.error.message}</div>}
      {start.isError && <div className="alert">{start.error.message}</div>}
      {updateBatchSize.isError && <div className="alert">{updateBatchSize.error.message}</div>}
      {jobAction.isError && <div className="alert">{jobAction.error.message}</div>}
      {datasets.data && (
        <div className="table-wrap">
          <table className="datasets-table">
            <thead><tr><th>Dataset</th><th>Batch size (rows)</th><th>Phase</th><th>Download</th><th>Import</th></tr></thead>
            <tbody>
              {datasets.data.data.map((dataset) => (
                <tr key={dataset.name}>
                  <td>{dataset.name}</td>
                  <td>
                    <input
                      aria-label={`Batch size for ${dataset.name}`}
                      className="batch-size-input"
                      type="number"
                      min={100}
                      max={1000000}
                      step={100}
                      value={batchSizes[dataset.name] ?? 5000}
                      onChange={(event) => {
                        const value = Number(event.target.value);
                        setBatchSizes((previous) => ({ ...previous, [dataset.name]: value }));
                      }}
                      onBlur={() => {
                        const value = batchSizes[dataset.name] ?? 5000;
                        if (value >= 100 && value <= 1000000) {
                          updateBatchSize.mutate({ name: dataset.name, batchSize: value });
                        }
                      }}
                    />
                  </td>
                  <td>{dataset.phase}</td>
                  <td>
                    <button
                      disabled={download.isPending || dataset.downloaded}
                      onClick={() => download.mutate(dataset.name)}
                    >
                      {download.isPending && download.variables === dataset.name
                        ? "Downloading…"
                        : dataset.downloaded
                          ? "Downloaded"
                          : "Download"}
                    </button>
                  </td>
                  <td>
                    <button
                      disabled={
                        start.isPending ||
                        download.isPending ||
                        updateBatchSize.isPending ||
                        !dataset.downloaded ||
                        !batchSizes[dataset.name]
                      }
                      onClick={() => start.mutate(dataset.name)}
                    >
                      Start import
                    </button>
                  </td>
                </tr>
              ))}
            </tbody>
          </table>
        </div>
      )}
      <h2>Import history</h2>
      {history.data && history.data.length === 0 && <p className="empty">No imports have started.</p>}
      {history.data && history.data.length > 0 && (
        <div className="table-wrap">
          <table>
            <thead>
              <tr>
                <th>Dataset / progress</th><th>Status</th><th>Processed</th><th>Inserted</th>
                <th>Updated</th><th>Skipped / errors</th><th>Speed / elapsed</th><th>Actions</th>
              </tr>
            </thead>
            <tbody>
              {history.data.map((job) => (
                <tr key={job.id}>
                  <td>
                    <strong>{job.dataset_name}</strong>
                    <div className="job-progress">
                      <progress
                        max={100}
                        value={job.progress_percent ?? undefined}
                        aria-label={`Import progress for ${job.dataset_name}`}
                      />
                      <small>
                        Line {(job.current_line ?? 0).toLocaleString()}
                        {job.progress_percent != null ? ` · ${job.progress_percent}%` : ""}
                      </small>
                    </div>
                  </td>
                  <td>{job.status}</td>
                  <td>{(job.records_processed ?? 0).toLocaleString()}</td>
                  <td>{(job.records_inserted ?? 0).toLocaleString()}</td>
                  <td>{(job.records_updated ?? 0).toLocaleString()}</td>
                  <td>{(job.records_skipped ?? 0).toLocaleString()} / {(job.records_failed ?? 0).toLocaleString()}</td>
                  <td>
                    {job.records_per_second?.toLocaleString(undefined, { maximumFractionDigits: 1 }) ?? "—"} rows/s
                    <br />{formatDuration(job.elapsed_seconds ?? 0)}
                  </td>
                  <td className="job-actions">
                    {["queued", "running", "cancelling"].includes(job.status) && (
                      <button
                        disabled={job.status !== "running" || jobAction.isPending}
                        onClick={() => jobAction.mutate({ jobId: job.id, action: "cancel" })}
                      >
                        {job.status === "cancelling" ? "Stopping…" : "Cancel"}
                      </button>
                    )}
                    {["cancelled", "failed", "interrupted"].includes(job.status) && (
                      <button
                        disabled={jobAction.isPending}
                        onClick={() => jobAction.mutate({ jobId: job.id, action: "resume" })}
                      >
                        Resume
                      </button>
                    )}
                    {(job.records_failed ?? 0) + (job.records_skipped ?? 0) > 0 && (
                      <a href={`${API_URL}/imports/jobs/${job.id}/errors.csv`}>Download errors CSV</a>
                    )}
                  </td>
                </tr>
              ))}
            </tbody>
          </table>
        </div>
      )}
    </section>
  );
}
