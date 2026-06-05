"""
config.py — Centralna konfiguracja pipeline'u do pobierania wpisów z mikrobloga Wykop.

Wszystkie parametry są ładowane z zmiennych środowiskowych (plik .env),
z sensownymi wartościami domyślnymi dla środowiska produkcyjnego.
"""

from __future__ import annotations

import os
from pathlib import Path

from pydantic import Field
from pydantic_settings import BaseSettings


class WykopConfig(BaseSettings):
    """
    Konfiguracja aplikacji ładowana ze zmiennych środowiskowych lub pliku .env.
    
    Wymagane zmienne:
        WYKOP_APP_KEY    — klucz aplikacji z dev.wykop.pl
        WYKOP_APP_SECRET — sekret aplikacji z dev.wykop.pl
    
    Opcjonalne zmienne mają sensowne wartości domyślne dla crawlera.
    """

    # ── Autoryzacja API ────────────────────────────────────────────────────────
    app_key: str = Field(..., alias="WYKOP_APP_KEY")
    app_secret: str = Field(..., alias="WYKOP_APP_SECRET")

    # ── Endpointy ──────────────────────────────────────────────────────────────
    base_url: str = Field(
        default="https://wykop.pl/api/v3",
        alias="WYKOP_BASE_URL",
    )
    auth_url: str = Field(
        default="https://wykop.pl/api/v3/auth",
        alias="WYKOP_AUTH_URL",
    )

    # ── Paginacja ──────────────────────────────────────────────────────────────
    # Maksymalna liczba wpisów na stronę (API Wykop zwraca max ~50)
    page_limit: int = Field(default=50, alias="WYKOP_PAGE_LIMIT")

    # ── Kontrola przepustowości (rate limiting) ────────────────────────────────
    # Opóźnienie między żądaniami w sekundach (ostrożne podejście: 0.5s)
    request_delay_seconds: float = Field(
        default=0.5,
        alias="WYKOP_REQUEST_DELAY",
    )
    # Maksymalna liczba równoległych żądań (zachowaj 1 dla bezpieczeństwa)
    max_concurrent_requests: int = Field(
        default=1,
        alias="WYKOP_MAX_CONCURRENT",
    )
    # Timeout pojedynczego żądania HTTP w sekundach
    request_timeout_seconds: float = Field(
        default=30.0,
        alias="WYKOP_REQUEST_TIMEOUT",
    )

    # ── Retry (ponowne próby przy błędach) ────────────────────────────────────
    max_retries: int = Field(default=5, alias="WYKOP_MAX_RETRIES")
    retry_min_wait_seconds: float = Field(default=2.0, alias="WYKOP_RETRY_MIN_WAIT")
    retry_max_wait_seconds: float = Field(default=60.0, alias="WYKOP_RETRY_MAX_WAIT")

    # ── Filtry jakości tekstu ─────────────────────────────────────────────────
    min_word_count: int = Field(default=200, alias="WYKOP_MIN_WORDS")
    min_char_count: int = Field(default=1000, alias="WYKOP_MIN_CHARS")
    # Maksymalny udział "szumu" (URL/tagi/wzmianki) w tekście [0.0–1.0]
    max_noise_ratio: float = Field(default=0.30, alias="WYKOP_MAX_NOISE_RATIO")

    # ── Ścieżki wyjściowe ─────────────────────────────────────────────────────
    output_dir: Path = Field(
        default=Path("output"),
        alias="WYKOP_OUTPUT_DIR",
    )
    checkpoint_dir: Path = Field(
        default=Path("checkpoints"),
        alias="WYKOP_CHECKPOINT_DIR",
    )
    log_dir: Path = Field(
        default=Path("logs"),
        alias="WYKOP_LOG_DIR",
    )

    # ── Zapis partiami ────────────────────────────────────────────────────────
    # Co ile rekordów zapisać do JSONL (unikamy trzymania wszystkiego w RAM)
    batch_size: int = Field(default=500, alias="WYKOP_BATCH_SIZE")
    # Co ile stron zapis checkpoint (możliwość wznowienia po awarii)
    checkpoint_every_n_pages: int = Field(
        default=50,
        alias="WYKOP_CHECKPOINT_INTERVAL",
    )

    # ── Logowanie ─────────────────────────────────────────────────────────────
    log_level: str = Field(default="INFO", alias="WYKOP_LOG_LEVEL")
    log_progress_every_n: int = Field(
        default=100,
        alias="WYKOP_LOG_PROGRESS_EVERY",
        description="Co ile wpisów logować postęp",
    )

    model_config = {
        "env_file": ".env",
        "env_file_encoding": "utf-8",
        "populate_by_name": True,
        "extra": "ignore",
    }

    def ensure_dirs(self) -> None:
        """Tworzy wymagane katalogi jeśli nie istnieją."""
        for directory in (self.output_dir, self.checkpoint_dir, self.log_dir):
            directory.mkdir(parents=True, exist_ok=True)


# Singleton konfiguracji — import z innych modułów
# Przykład: from config import settings
# UWAGA: Wymaga ustawienia zmiennych środowiskowych WYKOP_APP_KEY i WYKOP_APP_SECRET
def get_settings() -> WykopConfig:
    """Fabryka konfiguracji — ładuje ustawienia z .env lub środowiska."""
    return WykopConfig()  # type: ignore[call-arg]
