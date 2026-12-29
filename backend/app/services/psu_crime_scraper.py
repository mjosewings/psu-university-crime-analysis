from importlib.util import module_from_spec, spec_from_file_location
from pathlib import Path
from types import ModuleType


_SCRAPER_PATH = (
    Path(__file__).resolve().parents[3]
    / "src"
    / "scraping"
    / "psu_crime_scaper.py"
)


def _load_scraper() -> ModuleType:
    spec = spec_from_file_location("psu_crime_log_source_scraper", _SCRAPER_PATH)

    if spec is None or spec.loader is None:
        raise ImportError(f"Unable to load the Penn State scraper at {_SCRAPER_PATH}.")

    module = module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


_scraper = _load_scraper()

BASE_URL = _scraper.BASE_URL
CAMPUSES = _scraper.CAMPUSES
CAMPUS_FILTER_VALUES = _scraper.CAMPUS_FILTER_VALUES
parse_incidents = _scraper.parse_incidents
scrape_campus = _scraper.scrape_campus
scrape_campus_with_stats = _scraper.scrape_campus_with_stats