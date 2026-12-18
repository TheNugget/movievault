export const API_URL = import.meta.env.VITE_API_URL ?? "/api/v1";

export async function apiGet<T>(path: string): Promise<T> {
  const response = await fetch(`${API_URL}${path}`);
  if (!response.ok) {
    throw new Error(`API request failed (${response.status})`);
  }
  return response.json();
}

export type DashboardStats = {
  total_titles: number;
  total_movies: number;
  total_tv_series: number;
  total_episodes: number;
  total_people: number;
  total_characters: number;
  total_companies: number;
};

export type Title = {
  id: number;
  title_type: string;
  primary_title: string;
  original_title: string | null;
  start_year: number | null;
  runtime_minutes: number | null;
  imdb_tconst: string | null;
};

export type Person = {
  id: number;
  primary_name: string;
  birth_year: number | null;
  death_year: number | null;
  imdb_nconst: string | null;
};

export type Page<T> = {
  data: T[];
  pagination: { page: number; page_size: number; total: number; total_pages: number };
};
