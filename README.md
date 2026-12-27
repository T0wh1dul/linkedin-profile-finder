# LinkedIn Profile Finder

**Give it a list of names and companies. It finds the likely LinkedIn profile for each person, and tells you how sure it is.**

Looking people up one by one is slow, and it is easy to pick the wrong person with the same name. This Python tool searches Google through the [Serper.dev](https://serper.dev) API, rates every match, and shows the run on a live dashboard.

![The dashboard after a run: 8 of 8 rows done, with a chart of how sure each match is](docs/dashboard.png)

*All pictures use invented people.*

## What you get for each person

| Result | What it means |
|---|---|
| **HIGH** | A profile was found, and the search result shows both the name and the company |
| **MED** | A profile was found, and only the name is shown |
| **LOW** | A profile was found, but the text does not confirm it. Check it by hand |
| **NOT_FOUND** | No profile in the results |

It also guesses if the person is still at the same company (`SAME`), has probably moved (`MOVED`), or cannot be told (`UNKNOWN`).

![The results tab: a searchable table with a link for each person found, and a download button](docs/results.png)

## How it works

```mermaid
flowchart LR
  A[Your CSV] --> B[Up to 3 searches per person]
  B --> C{Searched before?}
  C -->|yes| D[Saved answer, no cost]
  C -->|no| E[Serper.dev API]
  D --> F[Rate the match]
  E --> F
  F --> G[New CSV and dashboard]
```

It searches for name and company first. If that finds nothing, it tries name and position, then name and location.

## What I took care of

- **You never pay twice for a found profile.** Every match is saved and used again.
- **A crash does not lose your work.** Each result is saved at once, and the tool keeps its place every 10 people. Start it again and it carries on from there.
- **A wrong API key pauses the run.** Nobody is marked "not found" because of a bad key.
- **You stay in control.** Start, pause, resume and stop from the dashboard.

## Try it

You need Python 3.11 or newer and your own Serper.dev API key.

```powershell
pip install -r requirements.txt
copy .env.example .env
```

Put your key in `.env`, then start the dashboard and press **Start**:

```powershell
python one_click.py --skip-install
```

`sample_input.csv` has eight invented people, so expect wrong or empty matches until you use your own list. Your CSV needs `ID` and `Name`. `Company`, `Position` and `Location` make the matches better.

To run without the dashboard, for the first 25 rows only:

```powershell
python main.py --limit 25
```

## What it cannot do

- It reads only what Google shows. It never opens LinkedIn or logs in to it, so old search results give old answers.
- Common names can still match the wrong person. Check HIGH matches too before you use them for something important.
- The job status is a guess from a short text, not a fact.
- If the internet is down for long, people can be marked "not found". Run those again.
- It handles one person at a time, so long lists take a while.

## Use it fairly

A list of names is personal data. Use only lists you are allowed to use, follow the privacy law where you and those people live, and delete what you no longer need. Your lists and results stay on your computer, apart from the searches sent to Serper.dev, and `.gitignore` keeps them out of Git.

## What's in here

| File | What it does |
|---|---|
| `main.py` | Goes through the list and saves the results |
| `dashboard.py` | The dashboard, made with Streamlit |
| `enrichment/query_builder.py` | Writes the searches |
| `enrichment/result_parser.py` | Finds the profile and rates it |
| `enrichment/serper_client.py` | Talks to Serper.dev, and tries again when the connection fails |
| `enrichment/query_cache.py` | Remembers past searches |

## License

[MIT](LICENSE). You may use, change and share this code. Keep the copyright line.

Created by [Towhid](https://towhid-ul.me).
