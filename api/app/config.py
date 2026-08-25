import os

DATABASE_URL = os.environ.get(
    "DATABASE_URL", "postgresql://stream:stream@postgres:5432/retail"
)
POOL_MIN = int(os.environ.get("POOL_MIN", "1"))
POOL_MAX = int(os.environ.get("POOL_MAX", "6"))
