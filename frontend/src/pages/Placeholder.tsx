export default function Placeholder({ title, note }: { title: string; note: string }) {
  return (
    <section>
      <h1>{title}</h1>
      <div className="placeholder">
        <p>{note}</p>
      </div>
    </section>
  );
}
