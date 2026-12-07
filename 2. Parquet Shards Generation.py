## Making several smaller parquets for processing

from pathlib import Path
import pyarrow as pa
import pyarrow.parquet as pq

SOURCE = Path("comb_df_final.parquet")
SHARD_DIR = Path("/new_restriction_shards_25k")
ROWS_PER_SHARD = 25_000

if not SOURCE.exists():
    raise FileNotFoundError(SOURCE)

if SHARD_DIR.exists() and any(SHARD_DIR.glob("part_*.parquet")):
    raise FileExistsError(
        f"{SHARD_DIR} already has shards; choose a new output directory."
    )

SHARD_DIR.mkdir(parents=True, exist_ok=True)

parquet_file = pq.ParquetFile(SOURCE)
total_rows = parquet_file.metadata.num_rows
print(f"Source rows: {total_rows:,}")
print(parquet_file.schema_arrow)

rows_written = 0

for shard_number, batch in enumerate(
    parquet_file.iter_batches(batch_size=ROWS_PER_SHARD)
):
    table = pa.Table.from_batches([batch], schema=parquet_file.schema_arrow)
    shard_path = SHARD_DIR / f"part_{shard_number:05d}.parquet"
    pq.write_table(table, shard_path, compression="zstd")

    rows_written += batch.num_rows
    print(
        f"Wrote {shard_path.name}: {batch.num_rows:,} rows "
        f"({rows_written:,}/{total_rows:,})",
        flush=True,
    )

print(f"Finished: {rows_written:,} rows in {shard_number + 1:,} shards")
