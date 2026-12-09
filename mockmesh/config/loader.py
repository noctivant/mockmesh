"""Loading of mock configuration.

Two kinds of configuration exist and both are loaded here:

* **Rules** – ``{"<section>": {"rules": [{"match": ..., "response": ...}]}}``
  for ``http``, ``aws``, ``azure``, ``gcp``, ``kafka`` and ``rabbitmq``.
  Sources, highest priority first: ``config_path`` file, the responses
  folder (``<folder>/<section>.json``), the built-in defaults.

* **Provider defaults** – per-provider response maps such as
  ``{"s3": {"GetObject": {...}}}`` from ``mockmesh/defaults/*.json``,
  overridable per key by ``<folder>/<provider>.json``.
  ``{_config.xxx}`` placeholders are resolved *after* merging, so a folder
  override of ``_config`` applies to built-in responses too.
"""
from __future__ import annotations

import copy
import json
import re
from pathlib import Path
from typing import Any, Dict, List, Literal, Optional, Union

from mockmesh.config.resolver import ConfigResolver
from mockmesh.config.validation import validate_rules
from mockmesh.core.errors import ConfigError
from mockmesh.core.logger import get_logger

_log = get_logger("config.loader")

DEFAULTS_DIR = Path(__file__).parent.parent / "defaults"

RULE_SECTIONS = ("http", "aws", "azure", "gcp", "kafka", "rabbitmq")
STREAMING_SECTIONS = ("kafka", "rabbitmq")

# provider-defaults file name -> how it is split into provider keys
PROVIDER_DEFAULT_FILES = ("aws", "azure", "gcp", "streaming", "nosql", "sql")

LoadMode = Literal["map", "rules"]


# ---------------------------------------------------------------------------
# JSON helpers
# ---------------------------------------------------------------------------

def read_json(path: Path) -> Any:
    """Parse a JSON file; log and return ``None`` on any error."""
    try:
        return json.loads(Path(path).read_text(encoding="utf-8"))
    except FileNotFoundError:
        _log.warning("JSON file not found", extra={"mm_path": str(path)})
    except json.JSONDecodeError as exc:
        _log.error("Malformed JSON file – ignored", extra={"mm_path": str(path), "mm_error": str(exc)})
    except OSError as exc:
        _log.error("Cannot read JSON file", extra={"mm_path": str(path), "mm_error": str(exc)})
    return None


_PLACEHOLDER_RE = re.compile(r"\{_config\.(\w+)\}")


def resolve_config_placeholders(data: Any, config: dict) -> Any:
    """Replace ``{_config.key}`` in strings with top-level string values of ``config``."""
    if isinstance(data, str):
        def _sub(m: re.Match) -> str:
            val = config.get(m.group(1))
            return val if isinstance(val, str) else m.group(0)
        return _PLACEHOLDER_RE.sub(_sub, data)
    if isinstance(data, dict):
        return {k: resolve_config_placeholders(v, config) for k, v in data.items()}
    if isinstance(data, list):
        return [resolve_config_placeholders(v, config) for v in data]
    return data


def _strip_meta(raw: dict) -> dict:
    return {k: v for k, v in raw.items() if not k.startswith("_") or k == "_config"}


def _load_raw_map(path: Path) -> Dict[str, Any]:
    raw = read_json(path)
    if raw is None:
        return {}
    if not isinstance(raw, dict):
        _log.error("Expected a JSON object", extra={"mm_path": str(path)})
        return {}
    return _strip_meta(raw)


def _merge_maps(base: Dict[str, Any], override: Dict[str, Any]) -> Dict[str, Any]:
    merged = dict(base)
    for key, value in override.items():
        if isinstance(value, dict) and isinstance(merged.get(key), dict):
            merged[key] = {**merged[key], **value}
        else:
            merged[key] = value
    return merged


def _resolve_map(data: Dict[str, Any]) -> Dict[str, Any]:
    config = data.get("_config") or {}
    return resolve_config_placeholders(data, config) if config else data


def load_json(path: Path, mode: LoadMode) -> Union[Dict[str, Any], List[dict]]:
    """Load a defaults/override file in ``map`` mode (dict) or ``rules`` mode (list)."""
    if mode == "map":
        return _resolve_map(_load_raw_map(Path(path)))
    raw = read_json(Path(path))
    rules = raw.get("rules") if isinstance(raw, dict) else None
    if not isinstance(rules, list):
        if raw is not None:
            _log.error('Expected {"rules": [...]}', extra={"mm_path": str(path)})
        return []
    return rules


def merge_override(
    base: Union[Dict[str, Any], List[dict]],
    override_path: "str | Path | None",
    mode: LoadMode,
) -> Union[Dict[str, Any], List[dict]]:
    """Merge an override file onto already-loaded defaults (kept for compatibility)."""
    if not override_path:
        return base
    if mode == "map":
        merged = _merge_maps(base, _load_raw_map(Path(override_path)))  # type: ignore[arg-type]
        return _resolve_map(merged)
    return list(load_json(Path(override_path), "rules")) + list(base)  # type: ignore[arg-type]


def find_service_override(folder: Optional[Path], name: str) -> Optional[str]:
    if not folder:
        return None
    p = Path(folder) / f"{name}.json"
    return str(p) if p.is_file() else None


# ---------------------------------------------------------------------------
# Provider defaults (map mode)
# ---------------------------------------------------------------------------

def load_all_provider_defaults(responses_folder: Optional[Path] = None,
                               extra: Optional[Dict[str, Path]] = None) -> Dict[str, Any]:
    """Return ``{"aws": {...}, "azure": {...}, "gcp": {...}, "kafka": [rules], ...}``.

    ``extra`` maps third-party plugin names to their own defaults file.
    """
    result: Dict[str, Any] = {}
    for name, path in (extra or {}).items():
        data = _load_raw_map(Path(path))
        override = find_service_override(responses_folder, name)
        if override:
            data = _merge_maps(data, _load_raw_map(Path(override)))
        result[name] = _resolve_map(data)
    for name in PROVIDER_DEFAULT_FILES:
        data = _load_raw_map(DEFAULTS_DIR / f"{name}.json")
        override = find_service_override(responses_folder, name)
        if override:
            data = _merge_maps(data, _load_raw_map(Path(override)))
            _log.info("Merged provider override", extra={"mm_provider": name, "mm_path": override})
        result[name] = _resolve_map(data)

    streaming = result.pop("streaming", {})
    for sub in STREAMING_SECTIONS:
        section = streaming.get(sub)
        if isinstance(section, dict):
            result[sub] = section.get("rules", [])
    nosql = result.pop("nosql", {})
    for sub in ("mongodb", "redis"):
        if sub in nosql:
            result[sub] = nosql[sub]
    return result


# ---------------------------------------------------------------------------
# Rules
# ---------------------------------------------------------------------------

def _rules_from_document(doc: Any) -> Dict[str, List[dict]]:
    """Extract ``{section: rules}`` from a rules document.

    Accepts ``{"kafka": {"rules": [...]}}`` as well as the streaming layout
    ``{"streaming": {"kafka": {"rules": [...]}}}``.
    """
    out: Dict[str, List[dict]] = {}
    if not isinstance(doc, dict):
        return out
    for section, data in doc.items():
        if section.startswith("_") or not isinstance(data, dict):
            continue
        if section == "streaming":
            for sub, rules in _rules_from_document(data).items():
                out.setdefault(sub, []).extend(rules)
            continue
        rules = data.get("rules")
        if isinstance(rules, list):
            out.setdefault(section, []).extend(rules)
    return out


def _read_user_document(path: Path) -> Any:
    try:
        return json.loads(Path(path).read_text(encoding="utf-8"))
    except json.JSONDecodeError as exc:
        raise ConfigError(f"{path}: not valid JSON – {exc}") from exc
    except OSError as exc:
        raise ConfigError(f"{path}: cannot be read – {exc}") from exc


def _document_shape_problems(doc: Any, source: str) -> List[str]:
    """Structural problems of a rules document (sections must be ``{"rules": [...]}``)."""
    if not isinstance(doc, dict):
        return [f"{source}: expected a JSON object of sections, got {type(doc).__name__}"]
    problems = []
    for section, data in doc.items():
        if section.startswith("_"):
            continue
        if not isinstance(data, dict):
            problems.append(f"{source}: {section}: expected {{\"rules\": [...]}}, got {type(data).__name__}")
            continue
        if section == "streaming":
            problems.extend(_document_shape_problems(data, f"{source}: streaming"))
            continue
        for key in data:
            if key != "rules" and not key.startswith("_") and key not in ("description", "comment"):
                problems.append(f"{source}: {section}: unknown key {key!r} (expected 'rules')")
    return problems


def _tag(rules: List[dict], tier: str) -> List[dict]:
    return [dict(r, _tier=tier) for r in rules if isinstance(r, dict)]


class ConfigLoader:
    """Loads rules (for :class:`ConfigResolver`) and provider defaults."""

    def __init__(
        self,
        user_config_path: Optional[str | Path] = None,
        responses_folder: Optional[Path] = None,
        recording_path: Optional[str | Path] = None,
    ) -> None:
        self.user_config_path = Path(user_config_path) if user_config_path else None
        self._responses_folder = Path(responses_folder) if responses_folder else None
        self._recording_path = Path(recording_path) if recording_path else None
        self._sources: Dict[str, str] = {}
        self._shape_problems: List[str] = []

    # -- sources --------------------------------------------------------

    def _load_defaults(self) -> Dict[str, List[dict]]:
        out: Dict[str, List[dict]] = {}
        for name in ("http", "aws", "azure", "gcp"):
            rules = _rules_from_document({name: _load_raw_map(DEFAULTS_DIR / f"{name}.json")})
            out.update(rules)
        out.update(_rules_from_document(_load_raw_map(DEFAULTS_DIR / "streaming.json")))
        return out

    def _load_folder_rules(self) -> Dict[str, List[dict]]:
        folder = self._responses_folder
        if not folder:
            return {}
        out: Dict[str, List[dict]] = {}
        for p in sorted(folder.glob("*.json")):
            doc = _read_user_document(p)
            if not isinstance(doc, dict):
                continue
            if p.stem == "streaming":
                rules = _rules_from_document(doc)
            elif isinstance(doc.get("rules"), list):
                rules = {p.stem: doc["rules"]}
            else:
                continue
            for k, v in rules.items():
                self._sources.setdefault(k, str(p))
                out.setdefault(k, []).extend(v)
        return out

    def _load_user(self) -> Dict[str, List[dict]]:
        path = self.user_config_path
        if not path:
            return {}
        if not path.exists():
            _log.warning("config_path not found – using defaults only", extra={"mm_path": str(path)})
            return {}
        doc = _read_user_document(path)
        self._shape_problems.extend(_document_shape_problems(doc, str(path)))
        rules = _rules_from_document(doc)
        for section in rules:
            self._sources.setdefault(section, str(path))
        return rules

    def _load_recording(self) -> Dict[str, List[dict]]:
        """Rules recorded by ``initialize(record=…)`` – replayed after the user's own rules."""
        path = self._recording_path
        if not path or not path.exists():
            return {}
        doc = _read_user_document(path)
        self._shape_problems.extend(_document_shape_problems(doc, str(path)))
        rules = _rules_from_document(doc)
        for section in rules:
            self._sources.setdefault(section, str(path))
        return rules

    # -- public ---------------------------------------------------------

    def load(self, *, validate: bool = True,
             known_sections: Optional[Dict[str, Optional[Any]]] = None) -> ConfigResolver:
        """Merge user rules, responses-folder rules and built-in default rules.

        With ``validate`` (default), user rules are checked and every problem
        is reported at once as :class:`~mockmesh.core.errors.ConfigError`.
        """
        self._sources, self._shape_problems = {}, []
        user, folder, defaults = self._load_user(), self._load_folder_rules(), self._load_defaults()
        for section, rules in self._load_recording().items():  # after the user's own rules
            folder = {**folder, section: folder.get(section, []) + rules}
        if validate:
            problems = list(self._shape_problems)
            for name, rules in (("user", user), ("folder", folder)):
                for section, section_rules in rules.items():
                    problems.extend(validate_rules({section: section_rules},
                                                   source=self._sources.get(section, name),
                                                   known_sections=known_sections))
            if problems:
                raise ConfigError(problems)
        sections = list(dict.fromkeys([*RULE_SECTIONS, *user, *folder, *defaults]))
        merged = {
            section: _tag(user.get(section, []), "user")
            + _tag(folder.get(section, []), "user")
            + _tag(defaults.get(section, []), "default")
            for section in sections
        }
        _log.info("Configuration loaded", extra={
            "mm_user_sections": sorted(user),
            "mm_folder_sections": sorted(folder),
            "mm_user_path": str(self.user_config_path or "none"),
            "mm_responses_folder": str(self._responses_folder or "none"),
        })
        return ConfigResolver(rules=merged)

    def load_flat(self) -> dict:
        """``{section: {"rules": [...]}}`` with highest-priority rules first."""
        user, folder, defaults = self._load_user(), self._load_folder_rules(), self._load_defaults()
        sections = set(user) | set(folder) | set(defaults)
        return {
            s: {"rules": copy.deepcopy(user.get(s, []) + folder.get(s, []) + defaults.get(s, []))}
            for s in sections
        }

    def load_provider_defaults(self, extra: Optional[Dict[str, Path]] = None) -> Dict[str, Any]:
        return load_all_provider_defaults(self._responses_folder, extra)
