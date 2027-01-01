"""Centralised application settings.

Defines the AppConfig Pydantic model. Nothing is instantiated at import
time: callers obtain a validated instance via load_config() (the CLI does
so once, in main()) and pass it explicitly to whatever needs it. Importing
this module therefore never reads the environment, validates paths, or
creates directories.

Classes:
    AppConfig: Pydantic settings model for application configuration.

Functions:
    load_config: Build and validate an AppConfig from the environment.
"""

from __future__ import annotations

import os
from pathlib import Path
from typing import Any, Dict, List, Optional

from loguru import logger
from pydantic import (
    Field,
    ValidationError,
    ValidationInfo,
    field_validator,
    model_validator,
)
from pydantic_settings import BaseSettings, SettingsConfigDict

__all__ = ["AppConfig", "load_config"]


def _parse_library_labels(raw: Optional[str]) -> Dict[str, str]:
    """Parse LIBRARY_LABELS (comma-separated ``label=folder`` pairs) into a label-to-folder mapping.

    Blank or unset gives an empty mapping. Labels are unique and must not end in ``.cross-seed``;
    each folder is one folder name in the media library.

    Raises:
        ValueError: On an empty or malformed entry, a repeated label, or an invalid label or folder.
    """
    if not raw or not raw.strip():
        return {}
    labels: Dict[str, str] = {}
    for entry in raw.split(","):
        label, sep, folder = entry.partition("=")
        label, folder = label.strip(), folder.strip()
        if not sep or not label or not folder or "=" in folder:
            raise ValueError(f"LIBRARY_LABELS entry must be label=folder, got {entry.strip()!r}")
        if label.endswith(".cross-seed"):
            raise ValueError(f"LIBRARY_LABELS label must not end in .cross-seed: {label!r}")
        if label in labels:
            raise ValueError(f"LIBRARY_LABELS repeats label {label!r}")
        if "/" in folder or "\\" in folder or folder in (".", ".."):
            raise ValueError(f"LIBRARY_LABELS folder must be a single folder name: {folder!r}")
        labels[label] = folder
    return labels


class AppConfig(BaseSettings):  # noqa: C901 – long but mostly field declarations
    """Application configuration loaded from environment variables (.env).

    All settings are loaded from environment variables with validation.
    Required settings will cause validation errors if missing or invalid.
    Optional settings have sensible defaults.

    Attributes:
        deluge_host: Hostname of the Deluge RPC server.
        deluge_port: Port number of the Deluge RPC server.
        deluge_username: Username for Deluge RPC authentication.
        deluge_password: Password for Deluge RPC authentication.
        deluge_torrent_base_remote_folder: Base folder for torrents on the Deluge server.
        deluge_media_base_remote_folder: Base folder for media on the Deluge server (reconciliation only).
        local_torrent_base_local_folder: Local base folder for torrent files.
        local_media_base_local_folder: Local base folder for media files.
        output_file: Path where output reports will be saved.
        sqlite_cache_path: Path to the SQLite database used for caching.
        cache_save_interval: How frequently to save cache during operations.
        min_file_size_mb: Minimum file size to process (in MB).
        deletion_consecutive_scans_threshold: Distinct days a file must be seen orphaned before deletion (multiple scans on one day count once).
        deletion_days_threshold: Number of days before deletion is considered.
        smtp_host: SMTP server hostname.
        smtp_port: SMTP server port.
        smtp_username: SMTP authentication username.
        smtp_password: SMTP authentication password.
        smtp_from_addr: Email address to send from.
        smtp_to_addrs: List of email addresses to send reports to.
        smtp_use_ssl: Whether to use SSL for SMTP connections.
        telegram_bot_token: Telegram bot API token.
        telegram_chat_id: Telegram chat ID for notifications.
        deluge_autoremove_label: Label used by Deluge autoremove plugin.
        radarr_url: Radarr base URL, used by the library duplicate cleanup.
        radarr_api_key: Radarr API key, used by the library duplicate cleanup.
        sonarr_url: Sonarr base URL, used by the library duplicate cleanup.
        sonarr_api_key: Sonarr API key, used by the library duplicate cleanup.
        library_labels: Base label to media library folder, parsed from LIBRARY_LABELS.
        extensions_blacklist: List of file extensions to ignore.
        local_subfolders_blacklist: List of subfolders to ignore.
    """

    # Required Deluge connection fields
    deluge_host: str = Field(alias="DELUGE_HOST")
    deluge_port: int = Field(alias="DELUGE_PORT")
    deluge_username: str = Field(alias="DELUGE_USERNAME")
    deluge_password: str = Field(alias="DELUGE_PASSWORD")

    # Base folders
    deluge_torrent_base_remote_folder: str = Field(alias="DELUGE_TORRENT_BASE_REMOTE_FOLDER")
    deluge_media_base_remote_folder: Optional[str] = Field(default=None, alias="DELUGE_MEDIA_BASE_REMOTE_FOLDER")
    local_torrent_base_local_folder: Path = Field(alias="LOCAL_TORRENT_BASE_LOCAL_FOLDER")
    local_media_base_local_folder: Path = Field(alias="LOCAL_MEDIA_BASE_LOCAL_FOLDER")

    # Output paths / files
    output_file: Path = Field(alias="OUTPUT_FILE")
    sqlite_cache_path: Path = Field(alias="APP_SQLITE_CACHE_PATH")

    # Optional thresholds and behaviour
    cache_save_interval: int = Field(default=25, alias="CACHE_SAVE_INTERVAL")
    min_file_size_mb: int = Field(default=10, alias="MIN_FILE_SIZE_MB")
    deletion_consecutive_scans_threshold: int = Field(default=7, alias="DELETION_CONSECUTIVE_SCANS_THRESHOLD")
    deletion_days_threshold: int = Field(default=7, alias="DELETION_DAYS_THRESHOLD")
    relabel_action_delay_days: int = Field(default=7, alias="RELABEL_ACTION_DELAY_DAYS")
    autoremove_min_consecutive_scans: int = Field(default=1, alias="AUTOREMOVE_MIN_CONSECUTIVE_SCANS")

    # Stuck cross-seed repair (see logic/stuck_repair.py). A stuck torrent is
    # only eligible once it has been paused-incomplete for at least this long,
    # and a repair run is skipped entirely below the free-space floor: the
    # recheck guard aborts on unexpected downloads, but a nearly-full pool
    # should not be gambling with Deluge's resume-during-recheck behaviour.
    repair_min_age_hours: float = Field(default=24.0, alias="REPAIR_MIN_AGE_HOURS")
    repair_min_free_gb: float = Field(default=10.0, alias="REPAIR_MIN_FREE_GB")
    # Files at least this large may be donor-matched on size alone (issue #1:
    # same release renamed); smaller files require name+size.
    repair_size_only_min_mb: float = Field(default=50.0, alias="REPAIR_SIZE_ONLY_MIN_MB")
    # During the verification recheck the torrent is speed-capped and the run
    # is aborted (and rolled back) if payload downloads exceed this.
    repair_max_download_speed_kib: float = Field(default=10.0, alias="REPAIR_MAX_DOWNLOAD_SPEED_KIB")
    repair_download_abort_mb: float = Field(default=1.0, alias="REPAIR_DOWNLOAD_ABORT_MB")
    # Hashing tens of GB takes a while; this bounds one torrent's recheck wait.
    repair_recheck_timeout_seconds: int = Field(default=7200, alias="REPAIR_RECHECK_TIMEOUT_SECONDS")

    # SMTP / e-mail
    smtp_host: Optional[str] = Field(default=None, alias="SMTP_HOST")
    smtp_port: int = Field(default=465, alias="SMTP_PORT")
    smtp_username: Optional[str] = Field(default=None, alias="SMTP_USERNAME")
    smtp_password: Optional[str] = Field(default=None, alias="SMTP_PASSWORD")
    smtp_from_addr: Optional[str] = Field(default=None, alias="SMTP_FROM_ADDR")
    raw_smtp_to_str: Optional[str] = Field(default=None, alias="SMTP_TO_ADDRS")
    smtp_to_addrs: List[str] = Field(default_factory=list, alias="_INTERNAL_SMTP_TO_LIST")
    smtp_use_ssl: bool = Field(default=True, alias="SMTP_USE_SSL")

    # Telegram
    telegram_bot_token: Optional[str] = Field(default=None, alias="TELEGRAM_BOT_TOKEN")
    telegram_chat_id: Optional[str] = Field(default=None, alias="TELEGRAM_CHAT_ID")

    # Misc
    deluge_autoremove_label: str = Field(default="othercat", alias="DELUGE_AUTOREMOVE_LABEL")

    # Library duplicate cleanup (logic/library_duplicates.py)
    radarr_url: Optional[str] = Field(default=None, alias="RADARR_URL")
    radarr_api_key: Optional[str] = Field(default=None, alias="RADARR_API_KEY")
    sonarr_url: Optional[str] = Field(default=None, alias="SONARR_URL")
    sonarr_api_key: Optional[str] = Field(default=None, alias="SONARR_API_KEY")
    raw_library_labels_str: Optional[str] = Field(default=None, alias="LIBRARY_LABELS")
    library_labels: Dict[str, str] = Field(default_factory=dict, alias="_INTERNAL_LIBRARY_LABELS")

    # Shadow fields for list parsing
    raw_extensions_blacklist_str: Optional[str] = Field(default=None, alias="EXTENSIONS_BLACKLIST")
    raw_local_subfolders_blacklist_str: Optional[str] = Field(default=None, alias="LOCAL_SUBFOLDERS_BLACKLIST")
    extensions_blacklist: List[str] = Field(default_factory=list, alias="_DONT_USE_EXT_LIST")
    local_subfolders_blacklist: List[str] = Field(default_factory=list, alias="_DONT_USE_SUB_LIST")

    model_config = SettingsConfigDict(env_file=".env", extra="ignore")

    # ---------------------------------------------------------------------
    # Validators
    # ---------------------------------------------------------------------

    @field_validator(
        "local_torrent_base_local_folder",
        "local_media_base_local_folder",
        mode="before",
    )
    def _validate_directory_path(cls, v: Any, info: ValidationInfo) -> Path:
        """Validate that the path exists, is a directory, and is readable.

        Args:
            v: The path value to validate.
            info: Validation context information.

        Returns:
            Path object if validation succeeds.

        Raises:
            ValueError: If the path doesn't exist, isn't a directory, or isn't readable.
        """
        path_obj = Path(v)
        if not path_obj.exists():
            raise ValueError(f"Path for {info.field_name} does not exist: {v}")
        if not path_obj.is_dir():
            raise ValueError(f"Path for {info.field_name} is not a directory: {v}")
        if not os.access(path_obj, os.R_OK):
            raise ValueError(f"Cannot read directory for {info.field_name}: {v}")
        return path_obj

    @field_validator("output_file", mode="before")
    def _validate_output_file_parent(cls, v: Any, info: ValidationInfo) -> Path:
        path_obj = Path(v)
        parent_dir = path_obj.parent
        if not parent_dir.exists():
            try:
                parent_dir.mkdir(parents=True, exist_ok=True)
                logger.debug("Created output_file parent directory: %s", parent_dir)
            except Exception as exc:  # noqa: BLE001
                raise ValueError(f"Parent directory for {info.field_name} did not exist and could not be created: {parent_dir}. Error: {exc}") from exc
        if not parent_dir.is_dir():
            raise ValueError(f"Parent path for {info.field_name} is not a directory: {parent_dir}")
        if not os.access(parent_dir, os.W_OK):
            raise ValueError(f"Parent directory for {info.field_name} is not writable: {parent_dir}")
        return path_obj

    @field_validator("sqlite_cache_path", mode="before")
    def _validate_sqlite_cache_path(cls, v: Any, info: ValidationInfo) -> Path:
        """Ensure the SQLite cache directory exists (create if necessary)."""
        path_obj = Path(v)
        parent_dir = path_obj.parent
        if not parent_dir.exists():
            try:
                parent_dir.mkdir(parents=True, exist_ok=True)
                logger.debug("Created SQLite parent directory: %s", parent_dir)
            except Exception as exc:  # noqa: BLE001
                raise ValueError(f"Parent directory for {info.field_name} did not exist and could not be created: {parent_dir}. Error: {exc}") from exc
        if not parent_dir.is_dir():
            raise ValueError(f"Parent path for {info.field_name} is not a directory: {parent_dir}")
        if not os.access(parent_dir, os.W_OK):
            raise ValueError(f"Parent directory for {info.field_name} is not writable: {parent_dir}")
        return path_obj

    @model_validator(mode="after")
    def _populate_parsed_lists(self) -> "AppConfig":
        default_ext_str = ".nfo,.srt,.jpg,.sfv,.txt,.png,.sub,.torrent,.plexmatch,.m3u,.json,.webp,.jpeg,.obj,.ini,.dtshd,.invalid"
        default_sub_str = "music,ebooks,courses"

        effective_ext_str = self.raw_extensions_blacklist_str or default_ext_str
        self.extensions_blacklist = [item.strip().lower() for item in effective_ext_str.split(",") if item.strip()]

        effective_sub_str = self.raw_local_subfolders_blacklist_str or default_sub_str
        self.local_subfolders_blacklist = [item.strip() for item in effective_sub_str.split(",") if item.strip()]

        # SMTP recipients
        if self.raw_smtp_to_str:
            self.smtp_to_addrs = [addr.strip() for addr in self.raw_smtp_to_str.split(",") if addr.strip()]

        self.library_labels = _parse_library_labels(self.raw_library_labels_str)
        autoremove = self.deluge_autoremove_label.casefold()
        for base in self.library_labels:
            for label in (base, base + ".cross-seed"):
                if label.casefold() == autoremove:
                    raise ValueError(f"LIBRARY_LABELS label {label!r} collides with DELUGE_AUTOREMOVE_LABEL {self.deluge_autoremove_label!r}")

        if self.autoremove_min_consecutive_scans < 1:
            logger.warning(
                "AUTOREMOVE_MIN_CONSECUTIVE_SCANS (%s) is less than 1. Clamping to 1.",
                self.autoremove_min_consecutive_scans,
            )
            self.autoremove_min_consecutive_scans = 1
        return self


# -------------------------------------------------------------------------
# Loading
# -------------------------------------------------------------------------
def load_config() -> AppConfig:
    """Build and validate an AppConfig from environment variables / .env.

    On validation failure each field error is logged before re-raising, so
    operators see *which* variables are wrong without a raw traceback.

    Raises:
        pydantic.ValidationError: If required settings are missing/invalid.
    """
    try:
        cfg = AppConfig()
    except ValidationError as exc:  # noqa: BLE001
        logger.error("!!! Configuration Error !!!")
        for detail in exc.errors():
            variable_name = detail.get("loc", ["Unknown"])[0]
            message = detail.get("msg", "Unknown error")
            logger.error("  {}: {}", variable_name, message)
        raise
    logger.info("Configuration loaded successfully from environment.")
    return cfg
