# Ground truth: how to

`ground_truth.py` runs every plugin's own code directly on a folder of images and saves the
taggings in a separate database called `ground_truth`. It doesn't use RabbitMQ, the media
downloader or go-server. Compare a pipeline's database with it to check that the pipeline ran
every step and stored every tagging.

All commands are run from the repository root (`python-loader-chaos/`).

## 1. Before the first run

You need:

- **Docker Desktop**, running.
- **psycopg2** in your Python: `pip install psycopg2-binary`.
- **Images** in a folder under `medias/`, for example `medias/keyframes_10`.
  Only `.jpg`, `.png` and `.bmp` files are used.

## 2. Start the database

```bash
docker compose -f docker-compose.standalone.yaml up -d db
```

This starts only Postgres, on port **5433** of your Mac. Nothing else from the pipeline needs to run.

## 3. Run it

```bash
python validation/ground_truth.py medias/keyframes_10
```

The first time, or after a plugin's `requirements.txt` or Dockerfile changes, add `--build`.
Edits to a plugin's `domain.py` are picked up without it.

```bash
python validation/ground_truth.py medias/keyframes_10 --build
```

To leave out slow steps, use `--skip`. The steps are `exif`, `colour`, `classifier`, `faces`
and `captioning`.

```bash
python validation/ground_truth.py medias/keyframes_10 --skip captioning
```

Skipping `classifier` also skips `faces`, because faces only run on images where the
classifier found people.

When it's done, it prints a table of tagsets with their number of taggings.

Each run **empties the `ground_truth` database first**, so it only ever holds the latest run.

## 4. Look at the result

To list every tagging (image, tagset, value):

```bash
docker compose -f docker-compose.standalone.yaml exec -T db psql -U postgres -d ground_truth < validation/taggings.sql
```

To save it as a CSV instead:

```bash
docker compose -f docker-compose.standalone.yaml exec -T db psql -U postgres -d ground_truth --csv < validation/taggings.sql > ground_truth.csv
```

To open an interactive prompt (`\dt` lists tables, `\q` quits):

```bash
docker compose -f docker-compose.standalone.yaml exec db psql -U postgres -d ground_truth
```

## 5. Compare with the pipeline

### With validate_dump (e2e_benchmark branch)

Every run also saves the `ground_truth` database as `ground_truth_<folder>.dump` in the folder you
ran it from (choose another path with `--dump`). It's the same `pg_dump` format `e2e_benchmark.py`
saves as `db.dump` for each run, so `tools/validate_dump.py` can compare the two:

```bash
python tools/validate_dump.py ground_truth_keyframes_100.dump bench_results/<label>_<time>/run_01/db.dump
```

The ground truth goes first, as the expected dump. Run the benchmark with
`--folder /app/medias/keyframes_100` so both dumps have the same image paths. validate_dump already
allows for face names and captions differing; it compares the faces as groups of images and only
checks that each image has a caption. It also compares the total number of taggings, so leave out
`--skip` here unless the pipeline skipped the same steps.

### With diff

The pipeline writes to the `loader-testing` database in the same container. Export both, then
diff them:

```bash
docker compose -f docker-compose.standalone.yaml exec -T db psql -U postgres -d loader-testing --csv < validation/taggings.sql > pipeline.csv
```

```bash
diff ground_truth.csv pipeline.csv
```

Lines starting with `<` are missing from the pipeline; lines starting with `>` are extra in it.
Only compare runs on the same images, and with the same steps skipped.

Some differences are expected:

- **Face names** (`Unknown1`, `Unknown2`, …) depend on the order the images were processed in.
  Compare `Number of faces` instead.
- **Captions** may vary slightly if the pipeline runs on a GPU.
- **Labels near the classifier's 0.40 confidence cut-off** can appear in one database and not
  the other.

## Troubleshooting

| Problem | Fix |
|---|---|
| "could not connect" or wrong data | Start the database (step 2). It's on port 5433, not 5432. |
| "No images in …" | The folder must be under `medias/` and contain `.jpg`, `.png` or `.bmp` files. |
| A plugin fails with a missing module | Run again with `--build`. |
| Errors listed at the end | Those images failed in that plugin. The rest are still saved. |
