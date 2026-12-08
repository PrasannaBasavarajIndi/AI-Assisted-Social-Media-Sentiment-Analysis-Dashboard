"""Configuration loading helper for the sentiment analysis pipeline."""

from __future__ import annotations

from pathlib import Path
from typing import Any

import yaml


PROJECT_ROOT = Path(__file__).resolve().parents[2]
DEFAULT_CONFIG_PATH = PROJECT_ROOT / "config" / "config.yaml"


def load_config(config_path: Path | None = None) -> dict[str, Any]:
    """Load YAML project configuration.

    Args:
        config_path: Optional path to a YAML config file. Defaults to
            ``config/config.yaml`` inside the project root.

    Returns:
        Parsed configuration dictionary.

    Raises:
        FileNotFoundError: If the configuration file does not exist.
    """
    path = config_path or DEFAULT_CONFIG_PATH
    if not path.exists():
        raise FileNotFoundError(f"Configuration file not found: {path}")

    with path.open("r", encoding="utf-8") as handle:
        data = yaml.safe_load(handle)

    if not isinstance(data, dict):
        raise ValueError(f"Invalid YAML configuration format in: {path}")
    return data


def resolve_project_path(relative_or_abs: str | Path) -> Path:
    """Resolve a path relative to the project root if not already absolute."""
    path = Path(relative_or_abs)
    return path if path.is_absolute() else PROJECT_ROOT / path


def build_hdfs_uri(default_fs: str, hdfs_path: str) -> str:
    """Combine HDFS base URI and directory/file path cleanly."""
    base = default_fs.rstrip("/")
    rel = hdfs_path if hdfs_path.startswith("/") else f"/{hdfs_path}"
    return f"{base}{rel}"
