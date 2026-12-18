import { useState } from "react";
import { useQuery } from "@tanstack/react-query";
import { apiGet, Page, Person, Title } from "../api";

export default function Browse({ kind }: { kind: "movie" | "tv" | "people" | "genres" }) {
  const [search, setSearch] = useState("");
  const [page, setPage] = useState(1);
  const isPeople = kind === "people";
  const typeParam = kind === "movie" ? "&type=movie" : kind === "tv" ? "&type=tvSeries" : "";

  const query = useQuery({
    queryKey: [kind, search, page],
    queryFn: () =>
      apiGet<Page<Title | Person>>(
        isPeople
          ? `/people/search?search=${encodeURIComponent(search)}&page=${page}&page_size=25`
          : kind === "genres"
            ? `/titles/search?page=${page}&page_size=25`
            : `/titles/search?search=${encodeURIComponent(search)}&page=${page}&page_size=25${typeParam}`,
      ),
  });

  const title = kind === "movie" ? "Movies" : kind === "tv" ? "Television" : kind === "people" ? "People" : "Genres";

  return (
    <section>
      <h1>{title}</h1>
      {kind !== "genres" && (
        <div className="toolbar">
          <input
            value={search}
            onChange={(event) => { setSearch(event.target.value); setPage(1); }}
            placeholder={isPeople ? "Search people" : "Search titles"}
          />
        </div>
      )}
      {query.isLoading && <p>Loading...</p>}
      {query.error && <div className="alert">Unable to load {title.toLowerCase()}.</div>}
      {query.data && (
        <>
          <div className="table-wrap">
            <table>
              <thead><tr><th>Name</th><th>Identifier</th><th>Type</th></tr></thead>
              <tbody>
                {query.data.data.map((item) => (
                  <tr key={item.id}>
                    <td>{"primary_title" in item ? item.primary_title : item.primary_name}</td>
                    <td>{"imdb_tconst" in item ? item.imdb_tconst ?? "-" : item.imdb_nconst ?? "-"}</td>
                    <td>{"title_type" in item ? item.title_type : "person"}</td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
          {query.data.data.length === 0 && <p className="empty">No records found.</p>}
          <div className="pagination">
            <button disabled={page <= 1} onClick={() => setPage((value) => value - 1)}>Previous</button>
            <span>Page {page} of {query.data.pagination.total_pages}</span>
            <button disabled={page >= query.data.pagination.total_pages} onClick={() => setPage((value) => value + 1)}>Next</button>
          </div>
        </>
      )}
    </section>
  );
}
