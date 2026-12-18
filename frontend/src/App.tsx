import { NavLink, Route, Routes } from "react-router-dom";
import {
  Building2,
  Database,
  Film,
  Gauge,
  Import,
  Settings,
  Tags,
  Tv,
  UserRound,
  UsersRound,
  ClipboardCheck,
} from "lucide-react";
import Dashboard from "./pages/Dashboard";
import Browse from "./pages/Browse";
import Placeholder from "./pages/Placeholder";
import ImportAdmin from "./pages/ImportAdmin";

const nav = [
  { to: "/", label: "Dashboard", icon: Gauge },
  { to: "/movies", label: "Movies", icon: Film },
  { to: "/television", label: "Television", icon: Tv },
  { to: "/people", label: "People", icon: UsersRound },
  { to: "/characters", label: "Characters", icon: UserRound },
  { to: "/companies", label: "Companies", icon: Building2 },
  { to: "/genres", label: "Genres", icon: Tags },
  { to: "/import", label: "Data Import", icon: Import },
  { to: "/quality", label: "Data Quality", icon: ClipboardCheck },
  { to: "/settings", label: "Settings", icon: Settings },
];

export default function App() {
  return (
    <div className="app-shell">
      <aside className="sidebar">
        <div className="brand"><Database size={21} /><span>MovieVault</span></div>
        <nav>
          {nav.map(({ to, label, icon: Icon }) => (
            <NavLink key={to} to={to} className={({ isActive }) => isActive ? "nav-item active" : "nav-item"}>
              <Icon size={18} /><span>{label}</span>
            </NavLink>
          ))}
        </nav>
      </aside>
      <main className="content">
        <Routes>
          <Route path="/" element={<Dashboard />} />
          <Route path="/movies" element={<Browse kind="movie" />} />
          <Route path="/television" element={<Browse kind="tv" />} />
          <Route path="/people" element={<Browse kind="people" />} />
          <Route path="/characters" element={<Placeholder title="Characters" note="Character data is available after IMDb principal imports." />} />
          <Route path="/companies" element={<Placeholder title="Companies" note="Planned: IMDb datasets do not provide production companies." />} />
          <Route path="/genres" element={<Browse kind="genres" />} />
          <Route path="/import" element={<ImportAdmin />} />
          <Route path="/quality" element={<Placeholder title="Data Quality" note="Validation reports are planned for the reconciliation phase." />} />
          <Route path="/settings" element={<Placeholder title="Settings" note="Application settings can be configured through the API." />} />
        </Routes>
      </main>
    </div>
  );
}
