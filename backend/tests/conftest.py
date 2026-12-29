import os


os.environ.setdefault(
    "DATABASE_URL",
    "sqlite:///:memory:",
)
os.environ.setdefault(
    "SOURCE_URL",
    "https://www.police.psu.edu/daily-crime-log",
)
