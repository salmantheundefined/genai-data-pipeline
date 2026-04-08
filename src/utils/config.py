"""
Configuration loader — reads YAML config and .env files.
"""
import os
from pathlib import Path

import yaml
from dotenv import load_dotenv


def load_config(config_path: str = "configs/config.yaml") -> dict:
    """Load pipeline configuration from YAML file."""
    load_dotenv()

    config_file = Path(config_path)
    if not config_file.exists():
        raise FileNotFoundError(
            f"Config file not found: {config_path}. "
            f"Copy configs/config.example.yaml to configs/config.yaml"
        )

    with open(config_file, "r") as f:
        config = yaml.safe_load(f)

    # Inject env vars for secrets
    config["genai"]["api_key"] = os.getenv("LLM_API_KEY", "")

    return config


def ensure_directories(config: dict) -> None:
    """Create required directories if they don't exist."""
    paths = config.get("paths", {})
    for key, path_str in paths.items():
        if key == "audit_db":
            Path(path_str).parent.mkdir(parents=True, exist_ok=True)
        else:
            Path(path_str).mkdir(parents=True, exist_ok=True)
