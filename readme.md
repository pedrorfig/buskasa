# Buskasa

This repository contains an app that helps future home owners to find the best real estate deals by leveraging the power of AI and analytics.

## Usage

1. Open your preferred browser
2. Go to https://buskasa.streamlit.app/ to access the app
3. Select the filters to adjust your results
4. Happy house hunting

## Local Development

### Prerequisites

- Python 3.12
- pip (Python package installer)
- Git

### Setup

1. Clone the repository:
```bash
git clone https://github.com/pedrorfig/buskasa.git
cd buskasa
```

2. Create and activate a virtual environment:
```bash
python -m venv .venv
# On Windows
.venv\Scripts\activate
# On macOS/Linux
source .venv/bin/activate
```

3. Install dependencies (`requirements.txt` is the app; `requirements-etl.txt` is the scraper):
```bash
pip install -r requirements.txt
pip install -r requirements-etl.txt
```

4. Set up environment variables:
   - Copy the `.env.example` file to `.env`
   - Fill in the required environment variables (API keys, database credentials, etc.)

### Running the App Locally

1. Start the Streamlit app:
```bash
streamlit run streamlit_app.py
```

2. Open your browser and navigate to `http://localhost:8501`

### Running the Tests

```bash
pip install -r requirements-dev.txt
pytest tests
```

### Updating the Database

To update the property listings database:

1. Make sure your environment variables are properly configured in `.env`

2. Run the ETL pipeline. It runs every search listed in `config/searches.yaml`:
```bash
python etl.py
```

To run only some searches, pass their ids:
```bash
python etl.py --only sp-apartment-sale --only rj-apartment-rental
```

To run only some neighbourhoods of those searches (case and accents are ignored):
```bash
python etl.py --only sp-apartment-sale --neighborhood "Bela Vista"
```

The GitHub Actions workflow `.github/workflows/daily_etl.yml` runs it every Monday. It can also be started by hand from the Actions tab, with an optional list of search ids and an optional comma-separated list of neighbourhoods. The run fails if any search errors or returns no listings, so a broken scraper shows up as a failed run.

Each search adds a row to the `etl_runs` table (neighbourhoods done, listings scraped, saved, new or changed, deactivated, and how many neighbourhoods hit ZAP's 1500-result cap). On GitHub the same numbers appear as a table on the run's summary page.

Each city's search location (`addressPointLat/Lon`, which the API seems to require) is set under `address_points` in `config/searches.yaml`.

The script will:
- Scrape property listings from ZAP Imóveis
- Process and clean the data
- Update the database with new listings
- Perform analysis on the properties
- Flag potential good deals

Note: The ETL process may take some time depending on the number of properties and your internet connection.

## Contributing

Contributions are welcome! If you have any suggestions or improvements, feel free to open an issue or submit a pull request.

## License

This project is licensed under the MIT License. See the [LICENSE](LICENSE) file for more information.
