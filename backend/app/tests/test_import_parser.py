import csv
import gzip
from pathlib import Path

from app.importers.imdb import get_downloaded_dataset, null_int, null_text, stream_tsv_batches


def test_null_text():
    assert null_text("\\N") is None
    assert null_text("The Matrix") == "The Matrix"


def test_null_int():
    assert null_int("\\N") is None
    assert null_int("1999") == 1999
    assert null_int("unknown") is None


def test_stream_tsv_batches_resumes_at_committed_gzip_offset(tmp_path: Path):
    dataset = tmp_path / "fixture.tsv.gz"
    with gzip.open(dataset, "wt", encoding="utf-8", newline="") as stream:
        writer = csv.writer(stream, delimiter="\t", lineterminator="\n")
        writer.writerow(["tconst", "primaryTitle"])
        writer.writerow(["tt1", "First"])
        writer.writerow(["tt2", "Second"])
        writer.writerow(["tt3", "Third"])

    batches = list(stream_tsv_batches(dataset, batch_size=2))
    assert [row[2]["tconst"] for row in batches[0]] == ["tt1", "tt2"]

    line_number, offset, _ = batches[0][-1]
    resumed = list(stream_tsv_batches(
        dataset,
        batch_size=2,
        start_line=line_number,
        start_offset=offset,
    ))
    assert [row[2]["tconst"] for row in resumed[0]] == ["tt3"]
    assert resumed[0][0][0] == 4


def test_stream_tsv_batches_supports_legacy_line_only_checkpoint(tmp_path: Path):
    dataset = tmp_path / "fixture.tsv.gz"
    with gzip.open(dataset, "wt", encoding="utf-8", newline="") as stream:
        stream.write("tconst\tprimaryTitle\n")
        stream.write("tt1\tFirst\n")
        stream.write("tt2\tSecond\n")
        stream.write("tt3\tThird\n")

    resumed = list(stream_tsv_batches(dataset, batch_size=2, start_line=3))
    assert [row[2]["tconst"] for row in resumed[0]] == ["tt3"]
    assert resumed[0][0][0] == 4


def test_stream_tsv_batches_treats_quotes_as_literal_tsv_data(tmp_path: Path):
    dataset = tmp_path / "quoted-title.tsv.gz"
    with gzip.open(dataset, "wt", encoding="utf-8", newline="") as stream:
        stream.write("tconst\tprimaryTitle\toriginalTitle\n")
        stream.write('tt1\t"Unbalanced title\t"Unbalanced title\n')

    batches = list(stream_tsv_batches(dataset, batch_size=10))
    assert len(batches) == 1
    assert batches[0][0][2] == {
        "tconst": "tt1",
        "primaryTitle": '"Unbalanced title',
        "originalTitle": '"Unbalanced title',
    }


def test_downloaded_dataset_requires_the_expected_gzip_header(tmp_path: Path, monkeypatch):
    from types import SimpleNamespace

    import app.importers.imdb as imdb

    monkeypatch.setattr(imdb, "get_settings", lambda: SimpleNamespace(import_path=tmp_path))
    monkeypatch.setattr(imdb, "PROJECT_ROOT", tmp_path)
    dataset = "title.ratings.tsv.gz"
    snapshot = tmp_path / dataset
    with gzip.open(snapshot, "wt", encoding="utf-8") as stream:
        stream.write("tconst\taverageRating\tnumVotes\n")

    assert get_downloaded_dataset(dataset) == snapshot.resolve()

    with gzip.open(snapshot, "wt", encoding="utf-8") as stream:
        stream.write("unexpected header\n")
    assert get_downloaded_dataset(dataset) is None
