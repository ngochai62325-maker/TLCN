"""Đọc và kiểm tra cấu hình 9 nguồn dữ liệu từ `source_registry.yaml`."""

from __future__ import annotations

import os
import re
from typing import Any, Dict, List, Optional
import yaml

from ingestion.core.config import ReadinessConfig, RetryConfig, SourceConfig
from ingestion.core.enums import ArtifactFormat, LoadStrategy, SourceType
from ingestion.utils.error_classifier import PermanentError


class RegistryValidationError(PermanentError):
    pass


class UniqueKeyLoader(yaml.SafeLoader):
    """YAML Loader không cho phép trùng tên khóa (key) ở cùng một cấp."""

    def construct_mapping(self, node: yaml.MappingNode, deep: bool = False) -> Dict[Any, Any]:
        mapping: Dict[Any, Any] = {}
        for key_node, value_node in node.value:
            key = self.construct_object(key_node, deep=deep)
            if key in mapping:
                raise RegistryValidationError(f"Duplicate configuration key in YAML: '{key}'")
            mapping[key] = self.construct_object(value_node, deep=deep)
        return mapping


class SourceRegistry:
    """Nạp và quản lý danh sách nguồn dữ liệu khai báo trong `source_registry.yaml`."""

    def __init__(self, registry_path: Optional[str] = None) -> None:
        if registry_path:
            self.registry_path = registry_path
        else:
            root = os.path.dirname(os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__)))))
            self.registry_path = os.path.join(root, "config", "ingestion", "source_registry.yaml")
        self._sources: Dict[str, SourceConfig] = {}
        self._aliases: Dict[str, str] = {}

    def load(self, validate: bool = True, validate_filesystem: bool = False) -> None:
        if not os.path.exists(self.registry_path):
            raise PermanentError(f"Registry file not found at {self.registry_path}")

        with open(self.registry_path, "r", encoding="utf-8") as f:
            data = yaml.load(f, Loader=UniqueKeyLoader)

        if not data or "sources" not in data:
            return
        if not isinstance(data["sources"], dict):
            raise RegistryValidationError("'sources' root element must be a dictionary.")

        self._sources.clear()
        self._aliases.clear()
        for source_id, raw in data["sources"].items():
            cfg = self._parse_source_config(source_id, raw)
            self._sources[source_id] = cfg
            for alias in cfg.aliases:
                self._aliases[alias] = source_id

        if validate:
            self.validate(validate_filesystem=validate_filesystem)

    @staticmethod
    def _parse_enum(enum_cls, raw_val: Any, source_id: str, field_name: str):
        if not raw_val:
            raise RegistryValidationError(f"Source '{source_id}' is missing required field '{field_name}'.")
        try:
            return enum_cls[raw_val]
        except KeyError:
            valid = [e.name for e in enum_cls]
            raise RegistryValidationError(f"Source '{source_id}' has invalid {field_name} '{raw_val}'. Expected {valid}.")

    def _parse_source_config(self, source_id: str, raw: dict) -> SourceConfig:
        if not isinstance(source_id, str) or not re.match(r"^[a-zA-Z0-9_-]+$", source_id):
            raise RegistryValidationError(f"Invalid source_id '{source_id}'.")
        if not isinstance(raw, dict):
            raise RegistryValidationError(f"Configuration for '{source_id}' must be a dictionary.")

        provider = raw.get("provider")
        dataset = raw.get("dataset")
        if not provider or not str(provider).strip():
            raise RegistryValidationError(f"Source '{source_id}' is missing required field 'provider'.")
        if not dataset or not str(dataset).strip():
            raise RegistryValidationError(f"Source '{source_id}' is missing required field 'dataset'.")

        source_type = self._parse_enum(SourceType, raw.get("source_type"), source_id, "source_type")
        load_strategy = self._parse_enum(LoadStrategy, raw.get("load_strategy"), source_id, "load_strategy")
        artifact_format = self._parse_enum(ArtifactFormat, raw.get("format"), source_id, "format")

        watermark_col = raw.get("watermark_column")
        if load_strategy == LoadStrategy.INCREMENTAL and not watermark_col:
            raise RegistryValidationError(f"INCREMENTAL source '{source_id}' must specify 'watermark_column'.")

        local_path = raw.get("local_path")
        local_fallback = raw.get("local_fallback")
        endpoint = raw.get("endpoint") or raw.get("source_url")
        enabled = bool(raw.get("enabled", True))
        if enabled and source_type == SourceType.LOCAL_FILE and not (local_path or local_fallback):
            raise RegistryValidationError(f"Enabled LOCAL_FILE source '{source_id}' must specify 'local_path'.")

        expected_columns = raw.get("expected_columns")
        if expected_columns is not None and not isinstance(expected_columns, (list, tuple)):
            raise RegistryValidationError(f"Source '{source_id}' has invalid 'expected_columns'.")

        raw_aliases = raw.get("aliases", [])
        aliases = [raw_aliases] if isinstance(raw_aliases, str) else list(raw_aliases or [])

        return SourceConfig(
            source_id=source_id,
            provider=str(provider),
            dataset=str(dataset),
            source_type=source_type,
            load_strategy=load_strategy,
            format=artifact_format,
            endpoint=endpoint,
            local_path=local_path,
            local_fallback=local_fallback,
            chunk_size=raw.get("chunk_size", 50_000),
            encoding=raw.get("encoding", "utf-8"),
            readiness=ReadinessConfig(**raw["readiness"]) if raw.get("readiness") else ReadinessConfig(),
            retry=RetryConfig(**raw["retry"]) if raw.get("retry") else RetryConfig(),
            frequency=raw.get("frequency", "annual"),
            watermark_column=watermark_col,
            business_key=raw.get("business_key"),
            partition_column=raw.get("partition_column"),
            expected_columns=list(expected_columns) if expected_columns else None,
            adapter_class=raw.get("adapter_class", ""),
            extra=raw.get("extra", {}),
            source_name=raw.get("source_name") or f"{provider} - {dataset}",
            enabled=enabled,
            schema_status=raw.get("schema_status") or ("defined" if expected_columns else "pending_adapter_profiling"),
            expected_schema=raw.get("expected_schema"),
            aliases=aliases,
        )

    def validate(self, validate_filesystem: bool = False) -> None:
        if not self._sources:
            raise RegistryValidationError("SourceRegistry has no registered sources.")
        for source_id, cfg in self._sources.items():
            if cfg.enabled and cfg.source_type == SourceType.LOCAL_FILE:
                path = cfg.local_path or cfg.local_fallback
                if not path:
                    raise RegistryValidationError(f"Enabled source '{source_id}' is missing a local path.")
                if validate_filesystem and not os.path.exists(path):
                    raise RegistryValidationError(f"Local path '{path}' for '{source_id}' does not exist.")

    def get_source(self, source_id: str) -> SourceConfig:
        if source_id in self._sources:
            return self._sources[source_id]
        if source_id in self._aliases:
            return self._sources[self._aliases[source_id]]
        raise PermanentError(f"Source ID '{source_id}' not found in registry.")

    def has_source(self, source_id: str, include_aliases: bool = True) -> bool:
        return source_id in self._sources or (include_aliases and source_id in self._aliases)

    def list_sources(self, include_aliases: bool = False) -> List[str]:
        return list(self._sources.keys()) + (list(self._aliases.keys()) if include_aliases else [])

    def get_all_sources(self, enabled_only: bool = False) -> Dict[str, SourceConfig]:
        if enabled_only:
            return {k: v for k, v in self._sources.items() if v.enabled}
        return self._sources.copy()
