"""
models.py — Modele danych (Pydantic v2) używane w całym pipeline'ie.

Hierarchia modeli:
    RawEntry          ← surowa odpowiedź z API Wykop
    CleanedEntry      ← wpis po oczyszczeniu i walidacji jakości
    PaginationMeta    ← metadane paginacji z odpowiedzi API
    ApiResponse       ← pełna odpowiedź endpointu /entries
    CheckpointState   ← stan checkpointu do wznowienia crawlowania
    CrawlStats        ← statystyki sesji crawlowania
"""

from __future__ import annotations

from datetime import datetime
from typing import Any, Optional

from pydantic import BaseModel, Field, field_validator


# ══════════════════════════════════════════════════════════════════════════════
# Modele API (surowe dane z Wykop)
# ══════════════════════════════════════════════════════════════════════════════

class RawEntry(BaseModel):
    """
    Reprezentacja surowego wpisu z API Wykop v3.
    
    Zachowujemy tylko pola niezbędne do ekstrakcji treści.
    Celowo pomijamy: autor, score, komentarze, URL, metadane mediów.
    
    Pole `content` może zawierać HTML, markdown, wzmianki i hashtagi —
    do oczyszczenia przez TextCleaner.
    """

    id: int = Field(..., description="Unikalny identyfikator wpisu")
    content: Optional[str] = Field(
        default=None,
        description="Treść wpisu (może zawierać HTML/markdown/emoji)",
    )
    created_at: Optional[str] = Field(
        default=None,
        description="Data i czas publikacji w formacie ISO 8601",
    )

    model_config = {"extra": "ignore"}  # ignoruj nieznane pola z API

    @field_validator("content", mode="before")
    @classmethod
    def content_to_str(cls, v: Any) -> Optional[str]:
        """Konwertuje None lub nieoczekiwane typy do stringa."""
        if v is None:
            return None
        return str(v)


class PaginationMeta(BaseModel):
    """
    Metadane paginacji zwracane przez API Wykop v3.
    
    Kluczowe pola dla crawlera:
        total        — łączna liczba wpisów we wszystkich stronach
        total_pages  — liczba stron (używamy do iteracji wstecznej)
        current_page — bieżąca strona
    """

    total: int = Field(default=0, description="Łączna liczba wpisów")
    count: int = Field(default=0, description="Liczba wpisów na bieżącej stronie")
    per_page: int = Field(default=25, description="Wpisów na stronę")
    current_page: int = Field(default=1, description="Bieżąca strona")
    total_pages: int = Field(default=1, description="Łączna liczba stron")

    model_config = {"extra": "ignore"}


class ApiResponse(BaseModel):
    """
    Pełna odpowiedź endpointu GET /entries.
    
    Struktura: { "data": [...], "pagination": {...} }
    """

    data: list[dict[str, Any]] = Field(
        default_factory=list,
        description="Lista surowych wpisów",
    )
    pagination: Optional[PaginationMeta] = Field(
        default=None,
        description="Metadane paginacji",
    )

    model_config = {"extra": "ignore"}


# ══════════════════════════════════════════════════════════════════════════════
# Model oczyszczonego wpisu (docelowy format zapisu)
# ══════════════════════════════════════════════════════════════════════════════

class CleanedEntry(BaseModel):
    """
    Oczyszczony wpis gotowy do zapisu w korpusie.
    
    To jest docelowy rekord zapisywany w JSONL i Parquet.
    Zawiera wyłącznie treść semantyczną + metadane potrzebne do
    identyfikacji i filtrowania — bez danych osobowych autora.
    
    Przykładowy rekord JSONL:
    {
        "entry_id": 123456,
        "publication_date": "2025-01-01T12:00:00Z",
        "word_count": 356,
        "char_count": 2480,
        "cleaned_text": "Treść wpisu..."
    }
    """

    entry_id: int = Field(..., description="Oryginalny ID wpisu z Wykop")
    publication_date: str = Field(
        ...,
        description="Data publikacji w formacie ISO 8601 UTC",
    )
    word_count: int = Field(..., ge=0, description="Liczba słów po oczyszczeniu")
    char_count: int = Field(..., ge=0, description="Liczba znaków po oczyszczeniu")
    cleaned_text: str = Field(..., description="Oczyszczony tekst wpisu")
    text_hash: str = Field(
        ...,
        description="SHA256 oczyszczonego tekstu (do deduplicacji)",
    )

    model_config = {"extra": "forbid"}

    def to_jsonl_dict(self) -> dict[str, Any]:
        """
        Zwraca słownik do zapisu w JSONL.
        Pomija hash (wewnętrzny), eksportuje tylko pola finalne.
        """
        return {
            "entry_id": self.entry_id,
            "publication_date": self.publication_date,
            "word_count": self.word_count,
            "char_count": self.char_count,
            "cleaned_text": self.cleaned_text,
        }


# ══════════════════════════════════════════════════════════════════════════════
# Modele stanu crawlera (checkpoint + statystyki)
# ══════════════════════════════════════════════════════════════════════════════

class CheckpointState(BaseModel):
    """
    Stan checkpointu umożliwiający wznowienie crawlowania po awarii.
    
    Zapisywany do pliku JSON po każdych N stronach.
    Strategia crawlowania: iteracja od total_pages do 1 (od najstarszych).
    
    Pola:
        last_processed_page  — ostatnia przetworzona strona (malejąco)
        total_pages          — łączna liczba stron (znana po pierwszym żądaniu)
        total_entries_saved  — ile wpisów zapisano łącznie
        seen_entry_ids       — zbiór ID wpisów już przetworzonych
        seen_text_hashes     — zbiór hashy tekstów już przetworzonych
        started_at           — timestamp rozpoczęcia crawlowania
        updated_at           — timestamp ostatniej aktualizacji
    """

    last_processed_page: int = Field(
        default=0,
        description="Ostatnia przetworzona strona (0 = nie zaczęto)",
    )
    total_pages: int = Field(
        default=0,
        description="Łączna liczba stron (ustalona po pierwszym żądaniu)",
    )
    total_entries_saved: int = Field(
        default=0,
        description="Łączna liczba zapisanych wpisów",
    )
    total_entries_rejected: int = Field(
        default=0,
        description="Łączna liczba odrzuconych wpisów",
    )
    seen_entry_ids: set[int] = Field(
        default_factory=set,
        description="Zbiór ID już przetworzonych wpisów",
    )
    seen_text_hashes: set[str] = Field(
        default_factory=set,
        description="Zbiór SHA256 hashy już przetworzonych tekstów",
    )
    started_at: str = Field(
        default_factory=lambda: datetime.utcnow().isoformat(),
        description="Timestamp rozpoczęcia w UTC",
    )
    updated_at: str = Field(
        default_factory=lambda: datetime.utcnow().isoformat(),
        description="Timestamp ostatniej aktualizacji w UTC",
    )

    model_config = {"extra": "ignore"}

    @property
    def next_page_to_process(self) -> int:
        """
        Zwraca następną stronę do przetworzenia.
        
        Crawlujemy od total_pages (najstarsze) do 1 (najnowsze).
        Jeśli last_processed_page == 0: zaczynamy od total_pages.
        """
        if self.last_processed_page == 0:
            return self.total_pages
        return self.last_processed_page - 1

    @property
    def is_complete(self) -> bool:
        """Zwraca True jeśli wszystkie strony zostały przetworzone."""
        return (
            self.total_pages > 0
            and self.last_processed_page <= 1
        )

    def touch(self) -> None:
        """Aktualizuje timestamp ostatniej modyfikacji."""
        self.updated_at = datetime.utcnow().isoformat()


class CrawlStats(BaseModel):
    """
    Statystyki bieżącej sesji crawlowania — do logowania postępu.
    """

    pages_processed: int = 0
    pages_remaining: int = 0
    entries_fetched: int = 0
    entries_saved: int = 0
    entries_rejected_quality: int = 0
    entries_rejected_duplicate: int = 0
    errors_api: int = 0
    session_start: datetime = Field(default_factory=datetime.utcnow)

    @property
    def acceptance_rate(self) -> float:
        """Procent akceptowanych wpisów."""
        if self.entries_fetched == 0:
            return 0.0
        return self.entries_saved / self.entries_fetched * 100

    def summary_line(self) -> str:
        """Zwraca linię podsumowania do logów."""
        elapsed = (datetime.utcnow() - self.session_start).total_seconds()
        rate = self.entries_saved / elapsed * 60 if elapsed > 0 else 0
        return (
            f"Strony: {self.pages_processed}/{self.pages_processed + self.pages_remaining} | "
            f"Zapisane: {self.entries_saved} | "
            f"Odrzucone: {self.entries_rejected_quality + self.entries_rejected_duplicate} | "
            f"Akceptacja: {self.acceptance_rate:.1f}% | "
            f"Tempo: {rate:.0f} wpisów/min | "
            f"Błędy API: {self.errors_api}"
        )
