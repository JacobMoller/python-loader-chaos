"""Build a ground-truth database of taggings, without the pipeline.

Every plugin's domain code (its domain.py, or `classify` for the Go colour
detector) is run directly on a folder of images, inside that plugin's own Docker
image, using the plugin source currently in the repository. There is no RabbitMQ, media downloader, orchestrator or go-server
involved. The taggings are then written into a separate Postgres database with
the same schema (ddl.sql) and the same get-or-create rules the go-server uses.

Compare a pipeline's database against this one (by medias.file_uri, tagset and
value) to check that the pipeline ran every step and stored every tagging.

Steps, in the order the pipeline's data flows:
  1. EXIF extractor     every image  -> Timestamp UTC, Location
  2. Colour detector    every image  -> Colors
  3. Classifier         every image  -> Image Classification
  4. Face recognition   images where the classifier saw people -> Number of faces, faces
  5. Captioning         every image  -> Caption

Not covered: geodatas and the date-hierarchy builder. They build places and
hierarchies from the EXIF taggings rather than tagging images themselves.

Usage (from the repository root, with the database running:
`docker compose -f docker-compose.standalone.yaml up -d db`):

    python validation/ground_truth.py medias/jmf
    python validation/ground_truth.py medias/jmf --skip captioning
    python validation/ground_truth.py medias/jmf --build      # after changing a plugin's requirements

The database is also saved as a pg_dump file (ground_truth_<folder>.dump by
default), the same format e2e_benchmark.py saves as db.dump, so a pipeline run
can be checked with: python tools/validate_dump.py ground_truth_<folder>.dump <run>/db.dump
"""
import argparse
import json
import os
import subprocess
import sys
from pathlib import Path

import psycopg2

REPO = Path(__file__).resolve().parent.parent
VALIDATION_DIR = Path(__file__).resolve().parent
COMPOSE = ["docker", "compose", "-f", str(REPO / "docker-compose.standalone.yaml"), "--profile", "heavy"]

IMAGE_EXTENSIONS = (".jpg", ".png", ".bmp")

STEPS = ["exif", "colour", "classifier", "faces", "captioning"]

# Tag type of every tagset the plugins write to, as the pipeline creates them.
# 1 alphanumerical, 2 timestamp, 3 time, 4 date, 5 numerical.
TAG_TYPES = {
    "Timestamp UTC": 2,         # exif (tagset imported from LscTagsetFile.csv)
    "Location": 1,              # exif (tagset added with `cli.py add tagset Location 1`)
    "Colors": 1,                # colour detector
    "Image Classification": 1,  # classifier
    "Number of faces": 5,       # face recognition
    "faces": 1,                 # face recognition
    "Caption": 1,               # captioning
}
DEFAULT_DB = "postgresql://postgres:root@localhost:5433/ground_truth"  # the db container, published on 5433
PIPELINE_DB = "loader-testing"  # POSTGRES_DB of the db service in docker-compose.standalone.yaml

TYPED_TABLE = {1: "alphanumerical_tags", 2: "timestamp_tags", 3: "time_tags", 4: "date_tags", 5: "numerical_tags"}


# ── Running the plugins ──────────────────────────────────────────────

def run_in_plugin_image(service: str, command: list[str], images: list[Path], media_dir: Path,
                        mounts: list[str]) -> dict:
    """Run `command IMAGE...` in the plugin's image and return {image: result}.

    The images are mounted read-only at /media, plus the given mounts.
    """
    if not images:
        return {}
    in_container = {f"/media/{image.name}": image for image in images}
    volumes = [f"{media_dir}:/media:ro", *mounts]
    docker = COMPOSE + ["run", "--rm", "--no-deps", "-T"]
    for volume in volumes:
        docker += ["-v", volume]
    docker += ["--entrypoint", command[0], service, *command[1:], *in_container]
    print(f"  running {service} on {len(images)} image(s)...", flush=True)
    output = subprocess.run(docker, check=True, capture_output=True, text=True).stdout

    results = {}
    for line in output.splitlines():
        if line.startswith("GT "):        # Python plugins (run_plugin.py)
            result = json.loads(line[3:])
        elif line.startswith("{"):        # Go colour detector
            result = json.loads(line)
            if "error" not in result:
                result["taggings"] = [[result["tagset"], result["value"]]]
        else:
            continue
        results[in_container[result["path"]]] = result
    return results


def run_python_plugin(service: str, plugin: str, images, media_dir):
    """Run run_plugin.py, which imports the plugin's domain.py from the mounted source."""
    mounts = [
        f"{VALIDATION_DIR}:/validation:ro",
        f"{REPO / 'go-server' / 'plugins'}:/plugins:ro",
        f"{REPO / 'model_cache'}:/root/.cache",  # downloaded model weights survive between runs
    ]
    return run_in_plugin_image(service, ["python", "/validation/run_plugin.py", plugin], images, media_dir, mounts)


def run_colour_detector(images, media_dir):
    """`go run . classify`: compiles the current plugin source in its image and runs extractColor."""
    source = REPO / "go-server" / "plugins" / "standalone_color_detector"
    mounts = [f"{source}:/src/plugins/standalone_color_detector:ro"]
    return run_in_plugin_image("color-detector", ["go", "run", ".", "classify"], images, media_dir, mounts)


def collect(all_taggings: dict, errors: list, step: str, results: dict):
    """Add one step's results to all_taggings ({image: [(tagset, value), ...]})."""
    for image, result in results.items():
        if "error" in result:
            errors.append(f"{step}: {image.name}: {result['error']}")
            continue
        all_taggings[image].extend((tagset, value) for tagset, value in result["taggings"])


# ── Writing the database (same rules as go-server/server) ────────────

def check_database_server(dsn: str):
    """Stop early when --db points at a Postgres that is not the pipeline's db container.

    The db container is published on localhost:5433 because a Postgres installed
    on the Mac already uses 5432; any other server is caught here.
    """
    try:
        admin = psycopg2.connect(dsn.rsplit("/", 1)[0] + "/postgres")
    except psycopg2.OperationalError as e:
        sys.exit(f"Cannot connect to {dsn.rsplit('@', 1)[-1]}: {e}\n"
                 "Start the database: docker compose -f docker-compose.standalone.yaml up -d db")
    with admin.cursor() as cur:
        cur.execute("SELECT 1 FROM pg_database WHERE datname = %s", (PIPELINE_DB,))
        has_pipeline_db = cur.fetchone() is not None
    admin.close()
    if not has_pipeline_db and dsn == DEFAULT_DB:
        sys.exit(f"The Postgres on {dsn.rsplit('@', 1)[-1].rsplit('/', 1)[0]} has no {PIPELINE_DB!r} database, "
                 "so it is not the pipeline's db container. Pass --db with the address of the one to use.")


def reset_database(dsn: str, name: str):
    """Create the ground-truth database if needed and load a fresh schema from ddl.sql."""
    admin = psycopg2.connect(dsn.rsplit("/", 1)[0] + "/postgres")
    admin.autocommit = True
    with admin.cursor() as cur:
        cur.execute("SELECT 1 FROM pg_database WHERE datname = %s", (name,))
        if cur.fetchone() is None:
            cur.execute(f'CREATE DATABASE "{name}"')
    admin.close()

    conn = psycopg2.connect(dsn)
    with conn, conn.cursor() as cur:
        cur.execute((REPO / "ddl.sql").read_text())  # drops and recreates schema public
    conn.close()


def create_media(cur, file_uri: str) -> int:
    """Like CreateMedia: images get file_type 1 and their own path as thumbnail."""
    cur.execute("SELECT id FROM public.medias WHERE file_uri = %s", (file_uri,))
    row = cur.fetchone()
    if row:
        return row[0]
    cur.execute("INSERT INTO public.medias (file_uri, file_type, thumbnail_uri) VALUES (%s, 1, %s) RETURNING id",
                (file_uri, file_uri))
    return cur.fetchone()[0]


def create_tagset(cur, name: str, tag_type: int) -> int:
    """Like CreateTagSet: one tagset per name."""
    cur.execute("SELECT id, tagtype_id FROM public.tagsets WHERE name = %s", (name,))
    row = cur.fetchone()
    if row:
        if row[1] != tag_type:
            raise ValueError(f"tagset {name!r} exists with tag type {row[1]}, not {tag_type}")
        return row[0]
    cur.execute("INSERT INTO public.tagsets (name, tagtype_id) VALUES (%s, %s) RETURNING id", (name, tag_type))
    return cur.fetchone()[0]


def create_tag(cur, tagset_id: int, tag_type: int, value: str) -> int:
    """Like CreateTag: one tag per (tagset, value); the value lives in the table of its type."""
    table = TYPED_TABLE[tag_type]
    typed_value = int(value) if tag_type == 5 else value
    cur.execute(f"SELECT t.id FROM public.tags t JOIN public.{table} v ON v.id = t.id "
                f"WHERE t.tagset_id = %s AND t.tagtype_id = %s AND v.name = %s", (tagset_id, tag_type, typed_value))
    row = cur.fetchone()
    if row:
        return row[0]
    cur.execute("INSERT INTO public.tags (tagtype_id, tagset_id) VALUES (%s, %s) RETURNING id", (tag_type, tagset_id))
    tag_id = cur.fetchone()[0]
    cur.execute(f"INSERT INTO public.{table} (id, name, tagset_id) VALUES (%s, %s, %s)", (tag_id, typed_value, tagset_id))
    return tag_id


def create_tagging(cur, media_id: int, tag_id: int):
    """Like CreateTagging: a media gets a tag at most once."""
    cur.execute("INSERT INTO public.taggings (object_id, tag_id) SELECT %s, %s WHERE NOT EXISTS "
                "(SELECT 1 FROM public.taggings WHERE object_id = %s AND tag_id = %s)",
                (media_id, tag_id, media_id, tag_id))


def write_ground_truth(dsn: str, all_taggings: dict, uri_of):
    conn = psycopg2.connect(dsn)
    with conn, conn.cursor() as cur:
        for image, taggings in all_taggings.items():
            media_id = create_media(cur, uri_of(image))
            for tagset, value in taggings:
                tag_type = TAG_TYPES[tagset]
                tag_id = create_tag(cur, create_tagset(cur, tagset, tag_type), tag_type, value)
                create_tagging(cur, media_id, tag_id)
    conn.close()


def dump_database(name: str, path: Path):
    """Save the database with pg_dump -Fc, run inside the db container like e2e_benchmark.py's dump_db."""
    with open(path, "wb") as f:
        result = subprocess.run(COMPOSE + ["exec", "-T", "db", "pg_dump", "-U", "postgres", "-d", name, "-Fc"],
                                stdout=f, stderr=subprocess.PIPE)
    if result.returncode != 0:
        raise RuntimeError(f"pg_dump failed: {result.stderr.decode(errors='replace').strip()}")


def print_summary(dsn: str):
    conn = psycopg2.connect(dsn)
    with conn.cursor() as cur:
        cur.execute("""
            SELECT s.name, s.tagtype_id, count(DISTINCT t.id), count(tg.object_id), count(DISTINCT tg.object_id)
            FROM public.tagsets s
            LEFT JOIN public.tags t ON t.tagset_id = s.id
            LEFT JOIN public.taggings tg ON tg.tag_id = t.id
            GROUP BY s.name, s.tagtype_id ORDER BY s.name""")
        print(f"\n{'Tagset':<22}{'Type':>5}{'Tags':>7}{'Taggings':>10}{'Media':>7}")
        for name, tag_type, tags, taggings, media in cur.fetchall():
            print(f"{name:<22}{tag_type:>5}{tags:>7}{taggings:>10}{media:>7}")
        cur.execute("SELECT (SELECT count(*) FROM public.medias), (SELECT count(*) FROM public.taggings)")
        medias, taggings = cur.fetchone()
        print(f"\n{medias} media, {taggings} taggings")
    conn.close()


# ── Main ─────────────────────────────────────────────────────────────

def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("media_dir", type=Path, help="folder of images, inside the repository's medias/ folder")
    parser.add_argument("--db", default=DEFAULT_DB,
                        help="ground-truth database (created if missing, emptied on every run); by default "
                             "next to the pipeline's database in the db container")
    parser.add_argument("--uri-prefix", default="/app/medias",
                        help="where medias/ is mounted in the pipeline's containers; file_uri = prefix + path "
                             "below medias/, so it matches what `cli.py add medias` stores (default: /app/medias)")
    parser.add_argument("--skip", nargs="+", default=[], choices=STEPS, metavar="STEP",
                        help=f"steps to leave out, e.g. --skip captioning ({', '.join(STEPS)}); "
                             "skipping the classifier also skips faces, which only run on images it flagged")
    parser.add_argument("--dump", type=Path,
                        help="where to save the database as a pg_dump file, for tools/validate_dump.py "
                             "(default: ground_truth_<folder>.dump in the current folder)")
    parser.add_argument("--build", action="store_true",
                        help="rebuild the plugin images first (only needed when a plugin's dependencies change; "
                             "the plugin code itself is always taken from the repository)")
    args = parser.parse_args()

    media_dir = args.media_dir.resolve()
    images = sorted(p for p in media_dir.iterdir() if p.suffix.lower() in IMAGE_EXTENSIONS)
    if not images:
        sys.exit(f"No images ({', '.join(IMAGE_EXTENSIONS)}) in {media_dir}")
    medias_root = REPO / "medias"

    def uri_of(image: Path) -> str:
        return f"{args.uri_prefix}/{image.relative_to(medias_root)}"

    check_database_server(args.db)

    skip = set(args.skip)
    if "classifier" in skip:
        skip.add("faces")
    steps = [step for step in STEPS if step not in skip]

    if args.build:
        services = {"exif": "exif-extractor", "colour": "color-detector", "classifier": "classifier",
                    "faces": "face-recognition", "captioning": "captioning"}
        subprocess.run(COMPOSE + ["build", *(services[step] for step in steps)], check=True)

    print(f"Running {', '.join(steps)} on {len(images)} images from {media_dir}"
          + (f" (skipping {', '.join(s for s in STEPS if s in skip)})" if skip else ""))
    all_taggings = {image: [] for image in images}
    errors = []

    if "exif" in steps:
        collect(all_taggings, errors, "exif", run_python_plugin("exif-extractor", "exif", images, media_dir))
    if "colour" in steps:
        collect(all_taggings, errors, "colour", run_colour_detector(images, media_dir))
    if "classifier" in steps:
        classified = run_python_plugin("classifier", "classifier", images, media_dir)
        collect(all_taggings, errors, "classifier", classified)
        if "faces" in steps:
            with_people = [image for image in images if classified.get(image, {}).get("shows_people")]
            collect(all_taggings, errors, "faces",
                    run_python_plugin("face-recognition", "faces", with_people, media_dir))
    if "captioning" in steps:
        collect(all_taggings, errors, "captioning", run_python_plugin("captioning", "captioning", images, media_dir))

    db_name = args.db.rsplit("/", 1)[1]
    print(f"Writing the ground truth to database {db_name!r}")
    reset_database(args.db, db_name)
    write_ground_truth(args.db, all_taggings, uri_of)
    print_summary(args.db)

    dump_path = args.dump or Path(f"ground_truth_{media_dir.name}.dump")
    dump_database(db_name, dump_path)
    print(f"\nSaved the database as {dump_path}")

    if errors:
        print(f"\n{len(errors)} image(s) failed in a plugin and have no taggings from it:")
        for error in errors:
            print(f"  {error}")


if __name__ == "__main__":
    main()
