"""Rebuild validation metrics and answer.csv from the public data."""

import argparse
import json
import tempfile
from contextlib import contextmanager
from pathlib import Path
from time import perf_counter

from data import DAY, connect, data_directory, prepare_history
from ranking import evaluate, fit, write_answer
from retrieve import write_candidates
from snapshot import build_snapshot
from verify import verify_answer

REPO = Path(__file__).resolve().parents[1]
SPLITS = [
    ("train_early", -3 * DAY, 60_000),
    ("train", -2 * DAY, 60_000),
    ("valid", -DAY, 24_000),
    ("test", 0, None),
]


@contextmanager
def staged_file(output, suffix):
    # Create the file in the output directory so it inherits that directory's Windows ACL.
    with tempfile.NamedTemporaryFile(
        dir=output, prefix=".i2i-", suffix=suffix, delete=False
    ) as file:
        path = Path(file.name)
    try:
        yield path
    finally:
        path.unlink(missing_ok=True)


def run(source, work, output):
    work.mkdir(parents=True, exist_ok=True)
    output.mkdir(parents=True, exist_ok=True)
    start = perf_counter()
    # A private run directory keeps simultaneous runs and partial results independent.
    with tempfile.TemporaryDirectory(prefix="i2i-", dir=work) as folder:
        scratch = Path(folder)
        data = data_directory(source, scratch)
        history = prepare_history(data, scratch)
        for name, cutoff, size in SPLITS:
            fold = scratch / name
            fold.mkdir()
            with tempfile.TemporaryDirectory(dir=fold) as state:
                with connect(state, Path(state) / "snapshot.duckdb") as db:
                    active = build_snapshot(db, data, history, fold, cutoff, size, name.startswith("train"))
                    write_candidates(db, fold, cutoff, active, baseline=name == "valid")

        with connect(scratch) as db:
            early, train, valid, test = (scratch / name for name, _, _ in SPLITS)
            model, initial = fit(db, [early, train])
            results = {"training": initial, "validation": evaluate(db, valid, model)}
            model, results["final_training"] = fit(db, [early, train, valid])
            with staged_file(output, ".csv") as answer, staged_file(output, ".json") as metrics:
                write_answer(db, test, model, answer)
                results["submission"] = verify_answer(db, data, answer)
                report = json.dumps(results, indent=2, ensure_ascii=False) + "\n"
                metrics.write_text(report, encoding="utf-8")
                answer.replace(output / "answer.csv")
                metrics.replace(output / "metrics.json")
        print(report, flush=True)
    print(f"Finished in {perf_counter()-start:.1f}s", flush=True)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--data", required=True, type=Path, help="Public ZIP or directory with three Parquet files")
    parser.add_argument("--work", type=Path, default=REPO / ".work", help="Disk-backed temporary data")
    parser.add_argument("--output", type=Path, default=REPO, help="Directory for answer.csv and metrics.json")
    args = parser.parse_args()
    run(args.data.resolve(), args.work.resolve(), args.output.resolve())
