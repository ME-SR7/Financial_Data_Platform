
import os
from pathlib import Path

from dotenv import load_dotenv
from sqlalchemy import create_engine, text
from sqlalchemy.engine import URL


# 1. Locate project root
BASE_DIR = Path(__file__).resolve().parents[2]

# 2. Load environment variables from .env
load_dotenv(BASE_DIR / ".env")


# 3. Read database credentials
DB_HOST = os.getenv("DB_HOST")
DB_PORT = os.getenv("DB_PORT")
DB_NAME = os.getenv("DB_NAME")
DB_USER = os.getenv("DB_USER")
DB_PASSWORD = os.getenv("DB_PASSWORD")


# 4. Check required credentials
required_values = {
    "DB_HOST": DB_HOST,
    "DB_PORT": DB_PORT,
    "DB_NAME": DB_NAME,
    "DB_USER": DB_USER,
    "DB_PASSWORD": DB_PASSWORD
}

missing_values = [
    key for key, value in required_values.items()
    if not value
]

if missing_values:
    raise ValueError(
        f"Missing database settings: {missing_values}"
    )


# 5. Create database connection URL safely
DATABASE_URL = URL.create(
    drivername="postgresql+psycopg2",
    username=DB_USER,
    password=DB_PASSWORD,
    host=DB_HOST,
    port=int(DB_PORT),
    database=DB_NAME
)


# 6. Create SQLAlchemy engine
engine = create_engine(
    DATABASE_URL,
    pool_pre_ping=True
)


# 7. Test database connection
def test_connection():

    with engine.connect() as connection:

        result = connection.execute(
            text("SELECT version();")
        )

        print("PostgreSQL connection successful!")

        print("Database version:")
        print(result.scalar())


if __name__ == "__main__":
    test_connection()
