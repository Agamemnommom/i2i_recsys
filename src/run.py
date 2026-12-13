"""Обучение, временная проверка и создание answer.csv."""

import argparse
import json
import tempfile
from contextlib import contextmanager
from pathlib import Path
from time import perf_counter

from data import DAY, connect, data_directory, prepare_history
from diagnostics import evaluate_catalog, unseen_targets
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
    # Временный файл наследует права доступа папки с результатом.
    with tempfile.NamedTemporaryFile(
        dir=output, prefix=".i2i-", suffix=suffix, delete=False
    ) as file:
        path = Path(file.name)
    try:
        yield path
    finally:
        path.unlink(missing_ok=True)


def run(source, work, output, diagnostics=False):
    work.mkdir(parents=True, exist_ok=True)
    output.mkdir(parents=True, exist_ok=True)
    start = perf_counter()
    unseen = None
    # У каждого запуска своя временная папка.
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
                    if diagnostics and name == "valid":
                        unseen = unseen_targets(db, cutoff)

        with connect(scratch) as db:
            early, train, valid, test = (scratch / name for name, _, _ in SPLITS)
            model, initial = fit(db, [early, train])
            validation = evaluate(db, valid, model)
            if unseen is not None:
                validation["including_unseen_future_items"] = evaluate_catalog(db, valid, model, unseen)
            results = {"training": initial, "validation": validation}
            model, results["final_training"] = fit(db, [early, train, valid])
            with staged_file(output, ".csv") as answer, staged_file(output, ".json") as metrics:
                write_answer(db, test, model, answer)
                results["submission"] = verify_answer(db, data, answer)
                report = json.dumps(results, indent=2, ensure_ascii=False) + "\n"
                metrics.write_text(report, encoding="utf-8", newline="\n")
                answer.replace(output / "answer.csv")
                metrics.replace(output / "metrics.json")
        print(report, flush=True)
    print(f"Готово за {perf_counter()-start:.1f} с", flush=True)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--data", required=True, type=Path, help="Архив ZIP или папка с тремя файлами Parquet")
    parser.add_argument("--work", type=Path, default=REPO / ".work", help="Каталог временных данных")
    parser.add_argument("--output", type=Path, default=REPO, help="Каталог для answer.csv и metrics.json")
    parser.add_argument("--diagnostics", action="store_true", help="Дополнительная оценка неполного каталога")
    args = parser.parse_args()
    run(args.data.resolve(), args.work.resolve(), args.output.resolve(), diagnostics=args.diagnostics)
