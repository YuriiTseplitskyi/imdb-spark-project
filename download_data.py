"""Download the IMDb tables (about 2 GB) into data/imdb, or into the folder in IMDB_DATA."""
import os
import urllib.request
from pathlib import Path

TABLES = [
    "title.basics",
    "title.ratings",
    "title.crew",
    "title.akas",
    "title.episode",
    "title.principals",
    "name.basics",
]


def main():
    folder = Path(os.environ.get("IMDB_DATA", Path(__file__).parent / "data" / "imdb"))
    folder.mkdir(parents=True, exist_ok=True)
    for table in TABLES:
        target = folder / f"{table}.tsv.gz"
        if target.exists():
            print(f"{target.name}: already there")
            continue
        part = target.with_suffix(".part")
        urllib.request.urlretrieve(f"https://datasets.imdbws.com/{target.name}", part)
        part.replace(target)
        print(f"{target.name}: {target.stat().st_size / 1e6:.0f} MB")


if __name__ == "__main__":
    main()
