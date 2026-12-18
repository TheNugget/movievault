import { useQuery } from "@tanstack/react-query";
import { apiGet, DashboardStats } from "../api";

const labels: Array<[keyof DashboardStats, string]> = [
  ["total_titles", "Total titles"],
  ["total_movies", "Movies"],
  ["total_tv_series", "TV series"],
  ["total_episodes", "Episodes"],
  ["total_people", "People"],
  ["total_characters", "Characters"],
  ["total_companies", "Companies"],
];

export default function Dashboard() {
  const { data, isLoading, error } = useQuery({
    queryKey: ["dashboard"],
    queryFn: () => apiGet<DashboardStats>("/dashboard/stats"),
  });

  if (isLoading) return <section><h1>Dashboard</h1><p>Loading database statistics...</p></section>;
  if (error) return <section><h1>Dashboard</h1><div className="alert">Unable to load database statistics.</div></section>;

  return (
    <section>
      <h1>Dashboard</h1>
      <p className="eyebrow">Live database overview</p>
      <div className="stat-grid">
        {labels.map(([key, label]) => (
          <article className="stat-card" key={key}>
            <span>{label}</span>
            <strong>{data?.[key].toLocaleString()}</strong>
          </article>
        ))}
      </div>
    </section>
  );
}
