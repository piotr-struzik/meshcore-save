from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import yaml


@dataclass
class DedupeConfig:
    enabled: bool
    ttl_seconds: int


@dataclass
class LoggingConfig:
    save_messages: bool
    log_dir: str
    log_level: str
    log_format: str
    include_fields: list[str] = field(default_factory=lambda: ["sender", "text", "hops", "age"])


@dataclass
class MeshCoreConfig:
    device: str
    baudrate: int


@dataclass
class AppConfig:
    meshcore: MeshCoreConfig
    dedupe: DedupeConfig
    logging: LoggingConfig


def load_config(path: str = "config.yaml") -> AppConfig:
    config_path = Path(path)

    if not config_path.exists():
        raise FileNotFoundError(f"Config file not found: {config_path}")

    with config_path.open("r", encoding="utf-8") as f:
        raw: dict[str, Any] = yaml.safe_load(f) or {}

    return AppConfig(
        meshcore=MeshCoreConfig(
            device=raw.get("meshcore", {}).get("device", "/dev/ttyACM0"),
            baudrate=int(raw.get("meshcore", {}).get("baudrate", 115200)),
        ),
        dedupe=DedupeConfig(
            enabled=raw.get("dedupe", {}).get("enabled", True),
            ttl_seconds=int(raw.get("dedupe", {}).get("ttl_seconds", 3600)),
        ),
        logging=LoggingConfig(
            save_messages=raw.get("logging", {}).get("save_messages", True),
            log_dir=raw.get("logging", {}).get("log_dir", "logs"),
            log_level=raw.get("logging", {}).get("log_level", "INFO"),
            log_format=raw.get("logging", {}).get(
                "log_format",
                "%(asctime)s | %(sender)s | %(text)s",
            ),
            include_fields=raw.get("logging", {}).get(
                "include_fields",
                ["sender", "text", "hops", "age"],
            ),
        ),
    )
