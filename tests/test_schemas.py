"""Reads small made-up tables through the project's schemas and runs one join on them."""
import gzip
import importlib
import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

ROWS = {
    "title.basics": ["tconst\ttitleType\tprimaryTitle\toriginalTitle\tisAdult\tstartYear\tendYear\truntimeMinutes\tgenres",
                     "tt1\tmovie\tFirst\tFirst\t0\t1999\t\\N\t120\tDrama,War", "tt2\tmovie\tSecond\tSecond\t0\t2005\t\\N\t90\tComedy"],
    "title.ratings": ["tconst\taverageRating\tnumVotes", "tt1\t8.5\t2000", "tt2\t6.0\t50"],
    "title.crew": ["tconst\tdirectors\twriters", "tt1\tnm1\tnm2"],
    "title.akas": ["titleId\tordering\ttitle\tregion\tlanguage\ttypes\tattributes\tisOriginalTitle", "tt1\t1\tFirst\tUA\tuk\t\\N\t\\N\t0"],
    "title.episode": ["tconst\tparentTconst\tseasonNumber\tepisodeNumber", "tt3\ttt4\t1\t2"],
    "title.principals": ["tconst\tordering\tnconst\tcategory\tjob\tcharacters", "tt1\t1\tnm1\tactor\t\\N\t\\N"],
    "name.basics": ["nconst\tprimaryName\tbirthYear\tdeathYear\tprimaryProfession\tknownForTitles", "nm1\tSomeone\t1960\t\\N\tactor\ttt1"],
}


@pytest.fixture(scope="module")
def frames(tmp_path_factory):
    folder = tmp_path_factory.mktemp("imdb")
    for name, lines in ROWS.items():
        with gzip.open(folder / f"{name}.tsv.gz", "wt", encoding="utf-8") as f:
            f.write("\n".join(lines) + "\n")
    with pytest.MonkeyPatch.context() as patch:
        patch.setenv("IMDB_DATA", str(folder))
        schemas = importlib.import_module("schemas")
        yield schemas.data_frames
        schemas.spark.stop()


def test_every_table_has_its_columns(frames):
    for name, lines in ROWS.items():
        assert frames[name.replace(".", "_")].columns == lines[0].split("\t")


def test_numbers_are_parsed(frames):
    row = frames["title_basics"].filter("tconst = 'tt1'").first()
    assert (row.startYear, row.runtimeMinutes, row.endYear) == (1999, 120, None)


def test_long_dramas_with_high_rating(frames):
    joined = frames["title_basics"].join(frames["title_ratings"], "tconst")
    found = joined.filter("genres like '%Drama%' and runtimeMinutes >= 120 and averageRating > 8")
    assert [r.primaryTitle for r in found.collect()] == ["First"]
