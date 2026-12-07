from __future__ import annotations

import math
import os
import sys
import time
from concurrent.futures import ProcessPoolExecutor, as_completed
from pathlib import Path

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

from Bio.Restriction import AllEnzymes, Analysis, RestrictionBatch
from Bio.Seq import Seq


PROJECT_DIR = Path("MKS_OAS_Nano")
INPUT_DIR = PROJECT_DIR / "new_restriction_shards_25k"
OUTPUT_DIR = PROJECT_DIR / "final_restriction_results_hpc"

WORKERS = 16
PILOT_SHARDS = None
SEQUENCES_PER_WRITE = 250
PROGRESS_EVERY = 1_000

REGIONS = ("FR1", "CDR1", "FR2", "CDR2", "FR3", "CDR3", "FR4")
REGION_INDEX = {name: i for i, name in enumerate(REGIONS)}

OUTPUT_SCHEMA = pa.schema(
    [
        ("sequence_id", pa.string()),
        ("enzyme", pa.string()),
        ("num_sites", pa.int64()),
        *((region, pa.int64()) for region in REGIONS),
    ]
)

ENZYME_BATCH = None

def init_worker() -> None:
    global ENZYME_BATCH
    ENZYME_BATCH = RestrictionBatch(AllEnzymes)


def clean_intervals(raw_loc_ls) -> list[tuple[float, float]]:
    if raw_loc_ls is None:
        return []
    if isinstance(raw_loc_ls, float) and math.isnan(raw_loc_ls):
        return []

    try:
        entries = iter(raw_loc_ls)
    except TypeError:
        return []

    intervals = []
    for entry in entries:
        if hasattr(entry, "tolist"):
            entry = entry.tolist()
        if isinstance(entry, (list, tuple)) and len(entry) == 2:
            try:
                intervals.append((float(entry[0]), float(entry[1])))
            except (TypeError, ValueError):
                continue
    return intervals


def score_sequence(sequence_id, sequence_text: str, intervals):
    """Return rows for enzymes with at least one cut in a mapped region."""
    if len(intervals) < len(REGIONS):
        return []

    cut_map = Analysis(ENZYME_BATCH, Seq(sequence_text)).full()
    final_end = intervals[6][1]
    output = []

    for enzyme, cut_positions in cut_map.items():
        if not cut_positions:
            continue

        counts = [0] * len(REGIONS)
        for cut_pos in cut_positions:
            if cut_pos == final_end:
                counts[REGION_INDEX["FR4"]] += 1
                continue
            for region_i, (start, end) in enumerate(intervals[: len(REGIONS)]):
                if start <= cut_pos < end:
                    counts[region_i] += 1
                    break

        mapped_sites = sum(counts)
        if mapped_sites:
            output.append(
                (str(sequence_id), str(enzyme), mapped_sites, *counts)
            )
    return output


def rows_to_table(rows) -> pa.Table:
    values = {name: [] for name in OUTPUT_SCHEMA.names}
    for row in rows:
        for name, value in zip(OUTPUT_SCHEMA.names, row):
            values[name].append(value)
    return pa.Table.from_pydict(values, schema=OUTPUT_SCHEMA)


def process_shard(shard_path_str: str, output_dir_str: str):
    shard_path = Path(shard_path_str)
    output_dir = Path(output_dir_str)
    output_path = output_dir / f"hits_{shard_path.stem}.parquet"
    temp_path = output_dir / f".{output_path.name}.tmp"

    if output_path.exists():
        return shard_path.name, 0, 0, 0.0, True

    temp_path.unlink(missing_ok=True)

    started = time.perf_counter()
    writer = None
    processed = 0
    result_rows = 0
    pending_rows = []

    try:
        frame = pd.read_parquet(shard_path)
        if "sequence_id" in frame.columns:
            sequence_ids = frame["sequence_id"].to_numpy(copy=False)
        else:
            # sequence_id is stored as the Parquet index in this dataset.
            sequence_ids = frame.index.to_numpy(copy=False)

        for sequence_id, sequence_text, raw_locs in zip(
            sequence_ids,
            frame["sequence"].array,
            frame["loc_ls"].array,
        ):
            processed += 1
            if sequence_text is not None and not pd.isna(sequence_text):
                sequence_text = str(sequence_text).strip()
                if sequence_text:
                    pending_rows.extend(
                        score_sequence(
                            sequence_id,
                            sequence_text,
                            clean_intervals(raw_locs),
                        )
                    )

            if processed % SEQUENCES_PER_WRITE == 0 or processed == len(frame):
                if pending_rows:
                    table = rows_to_table(pending_rows)
                    if writer is None:
                        writer = pq.ParquetWriter(
                            temp_path, OUTPUT_SCHEMA, compression="snappy"
                        )
                    writer.write_table(table)
                    result_rows += len(pending_rows)
                    pending_rows.clear()

            if processed % PROGRESS_EVERY == 0 or processed == len(frame):
                elapsed = time.perf_counter() - started
                print(
                    f"{shard_path.name}: {processed:,}/{len(frame):,} sequences; "
                    f"{result_rows + len(pending_rows):,} result rows; "
                    f"{elapsed:.1f}s",
                    flush=True,
                )

        if writer is None:
            pq.write_table(rows_to_table([]), temp_path, compression="snappy")
        else:
            writer.close()
            writer = None

        os.replace(temp_path, output_path)
        elapsed = time.perf_counter() - started
        return shard_path.name, processed, result_rows, elapsed, False

    except BaseException:
        if writer is not None:
            writer.close()
        temp_path.unlink(missing_ok=True)
        raise


def main() -> int:
    if not INPUT_DIR.is_dir():
        raise FileNotFoundError(f"Input shard directory not found: {INPUT_DIR}")

    shards = sorted(INPUT_DIR.glob("part_*.parquet"))[:PILOT_SHARDS]
    if not shards:
        raise FileNotFoundError(f"No part_*.parquet files found in {INPUT_DIR}")

    OUTPUT_DIR.mkdir(parents=True, exist_ok=True)
    print(f"Input:  {INPUT_DIR}", flush=True)
    print(f"Output: {OUTPUT_DIR}", flush=True)
    print(
        f"Pilot: {len(shards)} shards, up to {WORKERS} worker processes; "
        f"completed files will be skipped on rerun.",
        flush=True,
    )

    started = time.perf_counter()
    completed = 0
    with ProcessPoolExecutor(
        max_workers=WORKERS,
        initializer=init_worker,
    ) as executor:
        futures = {
            executor.submit(process_shard, str(shard), str(OUTPUT_DIR)): shard
            for shard in shards
        }
        for future in as_completed(futures):
            name, sequences, result_rows, elapsed, skipped = future.result()
            completed += 1
            if skipped:
                print(
                    f"[{completed}/{len(shards)}] {name}: already complete; skipped",
                    flush=True,
                )
            else:
                print(
                    f"[{completed}/{len(shards)}] {name}: {sequences:,} sequences, "
                    f"{result_rows:,} result rows in {elapsed:.1f}s",
                    flush=True,
                )

    wall = time.perf_counter() - started
    print(f"Pilot finished in {wall / 60:.1f} minutes.", flush=True)
    return 0


if __name__ == "__main__":
    sys.exit(main())
