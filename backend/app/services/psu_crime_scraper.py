from app.services import psu_crime_source as _scraper

BASE_URL = _scraper.BASE_URL
CAMPUSES = _scraper.CAMPUSES
CAMPUS_FILTER_VALUES = _scraper.CAMPUS_FILTER_VALUES
parse_incidents = _scraper.parse_incidents
scrape_campus = _scraper.scrape_campus
scrape_campus_with_stats = _scraper.scrape_campus_with_stats