# IMDb analysis with PySpark

Questions about films, series and people, answered with Spark over the full public IMDb tables (about 2 GB compressed). University team
project, 2025, five people.

## How it works

`schemas.py` gives each of the seven IMDb tables a fixed schema and loads it as a Spark data frame. Each notebook answers six
questions with joins, window functions and aggregations, and saves the answers as CSV.

| Notebook | Example question | Author |
|---|---|---|
| `set_of_questions_AO` | Which TV series have the most consistent ratings across all episodes? | [@Alina5o](https://github.com/Alina5o) |
| `set_of_questions_MP` | What is the best film of each director among those with more than 10,000 votes? | [@Pechonkin17](https://github.com/Pechonkin17) |
| `set_of_questions_OP` | How do directors' ratings differ between their first five films and the later ones? | [@pyriholenka](https://github.com/pyriholenka) |
| `set_of_questions_SH` | Which comedies after 2010 with over 10,000 votes are rated highest? | [@Soncha19](https://github.com/Soncha19) |
| `set_of_questions_YT` | How do ratings of series with five or more seasons change from season to season? | [@YuriiTseplitskyi](https://github.com/YuriiTseplitskyi) |

## Structure

```
schemas.py          table schemas and data frames
tools.py            summary of a data frame
download_data.py    downloads the IMDb tables
notebooks/          one notebook per author, with outputs
tests/              the schemas on small made-up tables
```

## Run

With Docker:

```bash
docker compose up
```

Open the link with the token that Jupyter prints. In a Jupyter terminal, download the data, then open a notebook:

```bash
python download_data.py
```

Without Docker you need Python 3.11, Java 17 and `pip install -r requirements.txt`; start `jupyter lab` with `PYTHONPATH` set to the
repository folder.

## Test

Needs Python 3.11 and Java 17, no data:

```bash
pip install -r requirements.txt -r requirements-dev.txt
pytest
```

## Data

[IMDb Non-Commercial Datasets](https://developer.imdb.com/non-commercial-datasets/), for personal and non-commercial use. The tables
are not in this repository. They change daily, so new numbers differ from the saved outputs.

## My part

[@YuriiTseplitskyi](https://github.com/YuriiTseplitskyi): project setup, table schemas, the summary helper and `set_of_questions_YT`.
[@pyriholenka](https://github.com/pyriholenka) added the Docker Compose setup and the data download.

## Limits

- The notebooks and the Docker setup were not run again on the full data after the clean-up; the saved outputs are from April 2025.
- IMDb writes a missing value as `\N`. In text columns it stays as this text, so "is not null" filters do not remove it.

## License

None yet: this is team work and all authors have to agree.
