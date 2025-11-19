import os
from pathlib import Path
from typing import Optional

from dotenv import load_dotenv


def _load_env() -> None:
    # Load from .env at project root or config/.env
    project_root = Path(__file__).resolve().parents[2]
    candidates = [project_root / ".env", project_root / "config/.env"]
    for path in candidates:
        if path.exists():
            load_dotenv(path)
            break


_load_env()


def get_env(name: str, default: Optional[str] = None) -> str:
    value = os.getenv(name, default)
    if value is None:
        raise RuntimeError(f"Missing required environment variable: {name}")
    return value


