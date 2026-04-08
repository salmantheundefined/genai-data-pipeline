"""
Data fetcher — downloads real e-commerce datasets from public URLs.
Replaces sample data with actual Olist Brazilian E-Commerce data.
"""
import os
import yaml
import requests
from pathlib import Path
from string import Template

from src.utils.logger import get_logger

logger = get_logger(__name__)

# Default source URLs (Brazilian E-Commerce by Olist)
BASE_URL = "https://raw.githubusercontent.com/youssef02/Brazilian-E-Commerce-Public-Dataset-by-Olist/master"

DEFAULT_DATASETS = {
    "orders": f"{BASE_URL}/olist_orders_dataset.csv",
    "order_items": f"{BASE_URL}/olist_order_items_dataset.csv",
    "customers": f"{BASE_URL}/olist_customers_dataset.csv",
    "payments": f"{BASE_URL}/olist_order_payments_dataset.csv",
    "products": f"{BASE_URL}/olist_products_dataset.csv",
    "sellers": f"{BASE_URL}/olist_sellers_dataset.csv",
    "reviews": f"{BASE_URL}/olist_order_reviews_dataset.csv",
}


def load_data_sources_config(config_path: str = "configs/data_sources.yaml") -> dict:
    """Load data source configuration from YAML."""
    path = Path(config_path)
    if not path.exists():
        logger.warning(f"Data sources config not found at {config_path}, using defaults")
        return {}

    with open(path, "r") as f:
        raw = f.read()

    # Resolve ${base_url} template variable
    config = yaml.safe_load(raw)
    base_url = config.get("base_url", BASE_URL)

    datasets = {}
    for name, info in config.get("datasets", {}).items():
        url = info["url"].replace("${base_url}", base_url)
        datasets[name] = {
            "url": url,
            "format": info.get("format", "csv"),
            "description": info.get("description", ""),
        }

    return {"datasets": datasets, "gold_aggregations": config.get("gold_aggregations", {})}


def fetch_datasets(
    output_dir: str,
    datasets: dict = None,
    max_datasets: int = None,
) -> dict[str, str]:
    """
    Download datasets from URLs and save to local files.

    Args:
        output_dir: Directory to save downloaded files.
        datasets: Dict of {name: url} or {name: {url, format}}. Uses defaults if None.
        max_datasets: Limit number of datasets to download (for testing).

    Returns:
        Dict of {dataset_name: local_file_path}
    """
    if datasets is None:
        datasets = DEFAULT_DATASETS

    Path(output_dir).mkdir(parents=True, exist_ok=True)
    downloaded = {}

    for i, (name, info) in enumerate(datasets.items()):
        if max_datasets and i >= max_datasets:
            break

        # Handle both simple URL strings and dict configs
        if isinstance(info, str):
            url = info
            fmt = "csv"
        else:
            url = info["url"]
            fmt = info.get("format", "csv")

        output_file = os.path.join(output_dir, f"{name}.{fmt}")

        # Skip if already downloaded (cache)
        if os.path.exists(output_file) and os.path.getsize(output_file) > 100:
            logger.info(f"Fetch | {name} | cached ({os.path.getsize(output_file):,} bytes)")
            downloaded[name] = output_file
            continue

        logger.info(f"Fetch | {name} | downloading from {url[:80]}...")

        try:
            response = requests.get(url, timeout=60, stream=True)
            response.raise_for_status()

            with open(output_file, "wb") as f:
                for chunk in response.iter_content(chunk_size=8192):
                    f.write(chunk)

            size = os.path.getsize(output_file)
            logger.info(f"Fetch | {name} | downloaded ({size:,} bytes)")
            downloaded[name] = output_file

        except requests.RequestException as e:
            logger.error(f"Fetch | {name} | FAILED: {e}")
            continue

    logger.info(f"Fetch | {len(downloaded)}/{len(datasets)} datasets downloaded")
    return downloaded
