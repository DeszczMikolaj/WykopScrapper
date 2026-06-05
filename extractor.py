"""
extractor.py — Ekstrakcja, filtrowanie i walidacja jakości wpisów.

Odpowiedzialności:
    1. Odebranie surowego wpisu z klienta API
    2. Uruchomienie pipeline'u czyszczenia (TextCleaner)
    3. Walidacja jakości (min słowa, min znaki, noise ratio)
    4. Deduplicacja (entry_id + hash tekstu)
    5. Budowa modelu CleanedEntry
    6. Normalizacja daty publikacji do ISO 8601 UTC

Kryteria odrzucenia (w kolejności sprawdzania — od najtańszego):
    1. entry_id to duplikat                    → DUPLICATE_ID
    2. Pusty content w surowym wpisie          → EMPTY_CONTENT
    3. Tekst pusty po oczyszczeniu             → EMPTY_AFTER_CLEANING
    4. Za mało słów (< min_word_count)         → TOO_FEW_WORDS
    5. Za mało znaków (< min_char_count)       → TOO_FEW_CHARS
    6. Za dużo szumu (> max_noise_ratio)       → TOO_MUCH_NOISE
    7. Hash tekstu to duplikat                 → DUPLICATE_TEXT
"""

from __future__ import annotations

import logging
import re
from dataclasses import dataclass, field
from datetime import datetime, timezone
from enum import Enum, auto
from typing import Optional

from cleaner import TextCleaner
from deduplicator import Deduplicator, DuplicateReason
from models import CleanedEntry, RawEntry

logger = logging.getLogger(__name__)


class RejectionReason(Enum):
    """Powód odrzucenia wpisu przez extractor."""
    DUPLICATE_ID = auto()         # entry_id już widziano
    EMPTY_CONTENT = auto()        # Brak treści w surowym wpisie
    EMPTY_AFTER_CLEANING = auto() # Tekst pusty po oczyszczeniu
    TOO_FEW_WORDS = auto()        # Za mało słów
    TOO_FEW_CHARS = auto()        # Za mało znaków
    TOO_MUCH_NOISE = auto()       # Za dużo URL/tagów/wzmianek
    DUPLICATE_TEXT = auto()       # Identyczny tekst już widziano


@dataclass
class ExtractionResult:
    """Wynik ekstrakcji pojedynczego wpisu."""
    entry_id: int
    accepted: bool
    rejection_reason: Optional[RejectionReason] = None
    cleaned_entry: Optional[CleanedEntry] = None

    def __str__(self) -> str:
        if self.accepted:
            return f"Entry {self.entry_id}: ACCEPTED"
        return f"Entry {self.entry_id}: REJECTED ({self.rejection_reason.name if self.rejection_reason else 'unknown'})"


@dataclass
class ExtractionStats:
    """Statystyki ekstrakcji dla bieżącej sesji."""
    total_processed: int = 0
    total_accepted: int = 0
    rejections: dict = field(default_factory=lambda: {reason: 0 for reason in RejectionReason})

    @property
    def acceptance_rate(self) -> float:
        if self.total_processed == 0:
            return 0.0
        return self.total_accepted / self.total_processed * 100

    def record_rejection(self, reason: RejectionReason) -> None:
        """Rejestruje odrzucenie z podanym powodem."""
        self.total_processed += 1
        self.rejections[reason] = self.rejections.get(reason, 0) + 1

    def record_acceptance(self) -> None:
        """Rejestruje akceptację."""
        self.total_processed += 1
        self.total_accepted += 1

    def summary(self) -> str:
        """Podsumowanie statystyk do logów."""
        lines = [
            f"Przetworzono: {self.total_processed}",
            f"Zaakceptowano: {self.total_accepted} ({self.acceptance_rate:.1f}%)",
            "Odrzucone:",
        ]
        for reason, count in self.rejections.items():
            if count > 0:
                lines.append(f"  {reason.name}: {count}")
        return "\n".join(lines)


class EntryExtractor:
    """
    Koordynuje ekstrakcję, czyszczenie, filtrowanie i deduplicację wpisów.
    
    Użycie:
        extractor = EntryExtractor(
            cleaner=TextCleaner(),
            deduplicator=Deduplicator(),
            min_word_count=200,
            min_char_count=1000,
            max_noise_ratio=0.30,
        )
        
        result = extractor.extract(raw_entry)
        if result.accepted:
            storage.add(result.cleaned_entry)
    """

    def __init__(
        self,
        cleaner: TextCleaner,
        deduplicator: Deduplicator,
        min_word_count: int = 200,
        min_char_count: int = 1000,
        max_noise_ratio: float = 0.30,
    ) -> None:
        self.cleaner = cleaner
        self.deduplicator = deduplicator
        self.min_word_count = min_word_count
        self.min_char_count = min_char_count
        self.max_noise_ratio = max_noise_ratio
        self.stats = ExtractionStats()

    def extract(self, raw_entry: RawEntry) -> ExtractionResult:
        """
        Przetwarza surowy wpis przez pełny pipeline ekstrakcji.
        
        Kolejność sprawdzania jest zoptymalizowana:
        najtańsze sprawdzenia najpierw (ID lookup O(1)),
        najdroższe na końcu (czyszczenie tekstu).
        
        Args:
            raw_entry: Surowy wpis z API Wykop.
        
        Returns:
            ExtractionResult z wynikiem i opcjonalnym oczyszczonym wpisem.
        """
        entry_id = raw_entry.id

        # ── Krok 1: Wstępna deduplicacja po ID (O(1), najtańsza) ─────────────
        if self.deduplicator.is_duplicate_id(entry_id):
            self.stats.record_rejection(RejectionReason.DUPLICATE_ID)
            return ExtractionResult(
                entry_id=entry_id,
                accepted=False,
                rejection_reason=RejectionReason.DUPLICATE_ID,
            )

        # ── Krok 2: Sprawdź czy content istnieje ─────────────────────────────
        if not raw_entry.content or not raw_entry.content.strip():
            self.stats.record_rejection(RejectionReason.EMPTY_CONTENT)
            # Rejestruj ID żeby nie przetwarzać ponownie
            self.deduplicator.check_and_register(entry_id, "empty")
            return ExtractionResult(
                entry_id=entry_id,
                accepted=False,
                rejection_reason=RejectionReason.EMPTY_CONTENT,
            )

        # ── Krok 3: Czyszczenie tekstu ────────────────────────────────────────
        cleaning_result = self.cleaner.clean(raw_entry.content)

        # ── Krok 4: Sprawdź czy tekst nie jest pusty po czyszczeniu ──────────
        if cleaning_result.is_empty:
            self.stats.record_rejection(RejectionReason.EMPTY_AFTER_CLEANING)
            self.deduplicator.check_and_register(entry_id, "empty_after_clean")
            return ExtractionResult(
                entry_id=entry_id,
                accepted=False,
                rejection_reason=RejectionReason.EMPTY_AFTER_CLEANING,
            )

        # ── Krok 5: Sprawdź liczbę słów ──────────────────────────────────────
        if cleaning_result.word_count < self.min_word_count:
            logger.debug(
                "Entry %d odrzucony: %d słów < wymagane %d.",
                entry_id,
                cleaning_result.word_count,
                self.min_word_count,
            )
            self.stats.record_rejection(RejectionReason.TOO_FEW_WORDS)
            return ExtractionResult(
                entry_id=entry_id,
                accepted=False,
                rejection_reason=RejectionReason.TOO_FEW_WORDS,
            )

        # ── Krok 6: Sprawdź liczbę znaków ────────────────────────────────────
        if cleaning_result.char_count < self.min_char_count:
            logger.debug(
                "Entry %d odrzucony: %d znaków < wymagane %d.",
                entry_id,
                cleaning_result.char_count,
                self.min_char_count,
            )
            self.stats.record_rejection(RejectionReason.TOO_FEW_CHARS)
            return ExtractionResult(
                entry_id=entry_id,
                accepted=False,
                rejection_reason=RejectionReason.TOO_FEW_CHARS,
            )

        # ── Krok 7: Sprawdź noise ratio ───────────────────────────────────────
        if cleaning_result.noise_ratio > self.max_noise_ratio:
            logger.debug(
                "Entry %d odrzucony: noise ratio %.2f > max %.2f.",
                entry_id,
                cleaning_result.noise_ratio,
                self.max_noise_ratio,
            )
            self.stats.record_rejection(RejectionReason.TOO_MUCH_NOISE)
            return ExtractionResult(
                entry_id=entry_id,
                accepted=False,
                rejection_reason=RejectionReason.TOO_MUCH_NOISE,
            )

        # ── Krok 8: Deduplicacja po tekście (hash SHA256) ─────────────────────
        text_hash = Deduplicator.compute_hash(cleaning_result.cleaned_text)
        dup_reason = self.deduplicator.check_and_register(entry_id, text_hash)

        if dup_reason != DuplicateReason.NOT_DUPLICATE:
            reason_map = {
                DuplicateReason.DUPLICATE_ID: RejectionReason.DUPLICATE_ID,
                DuplicateReason.DUPLICATE_TEXT: RejectionReason.DUPLICATE_TEXT,
            }
            self.stats.record_rejection(reason_map[dup_reason])
            return ExtractionResult(
                entry_id=entry_id,
                accepted=False,
                rejection_reason=reason_map[dup_reason],
            )

        # ── Krok 9: Buduj oczyszczony wpis ───────────────────────────────────
        publication_date = self._normalize_date(raw_entry.created_at)

        cleaned_entry = CleanedEntry(
            entry_id=entry_id,
            publication_date=publication_date,
            word_count=cleaning_result.word_count,
            char_count=cleaning_result.char_count,
            cleaned_text=cleaning_result.cleaned_text,
            text_hash=text_hash,
        )

        self.stats.record_acceptance()

        logger.debug(
            "Entry %d zaakceptowany: %d słów, %d znaków.",
            entry_id,
            cleaning_result.word_count,
            cleaning_result.char_count,
        )

        return ExtractionResult(
            entry_id=entry_id,
            accepted=True,
            cleaned_entry=cleaned_entry,
        )

    def process_batch(self, raw_entries: list[RawEntry]) -> list[CleanedEntry]:
        """
        Przetwarza listę surowych wpisów i zwraca zaakceptowane.
        
        Args:
            raw_entries: Lista surowych wpisów z API.
        
        Returns:
            Lista oczyszczonych wpisów (tylko zaakceptowane).
        """
        accepted = []
        for raw_entry in raw_entries:
            result = self.extract(raw_entry)
            if result.accepted and result.cleaned_entry:
                accepted.append(result.cleaned_entry)
        return accepted

    @staticmethod
    def _normalize_date(date_str: Optional[str]) -> str:
        """
        Normalizuje datę do ISO 8601 UTC.
        
        Wykop może zwracać daty w różnych formatach:
            - "2025-01-01T12:00:00+01:00" (z timezone)
            - "2025-01-01T12:00:00Z" (UTC)
            - "2025-01-01 12:00:00" (bez timezone)
            - None (brak daty)
        
        Returns:
            ISO 8601 UTC string lub "1970-01-01T00:00:00Z" jeśli brak daty.
        """
        if not date_str:
            return "1970-01-01T00:00:00Z"

        # Próbujemy różnych formatów
        formats = [
            "%Y-%m-%dT%H:%M:%S%z",   # ISO 8601 z timezone
            "%Y-%m-%dT%H:%M:%SZ",     # ISO 8601 UTC
            "%Y-%m-%dT%H:%M:%S",      # ISO 8601 bez timezone
            "%Y-%m-%d %H:%M:%S",      # Bez T, bez timezone
        ]

        for fmt in formats:
            try:
                dt = datetime.strptime(date_str.replace("+00:00", "Z").strip(), fmt)
                # Jeśli bez timezone — zakładamy UTC
                if dt.tzinfo is None:
                    dt = dt.replace(tzinfo=timezone.utc)
                # Konwertuj do UTC
                dt_utc = dt.astimezone(timezone.utc)
                return dt_utc.strftime("%Y-%m-%dT%H:%M:%SZ")
            except ValueError:
                continue

        # Fallback: zwróć oryginalną wartość jeśli nie udało się sparsować
        logger.debug("Nie udało się sparsować daty: %s", date_str)
        return date_str or "1970-01-01T00:00:00Z"

    def get_deduplicator_state(self) -> tuple[set[int], set[str]]:
        """Zwraca aktualny stan deduplicatora (do zapisu w checkpoincie)."""
        return self.deduplicator.get_state()

    def log_stats(self) -> None:
        """Loguje aktualne statystyki ekstrakcji."""
        logger.info("=== Statystyki ekstrakcji ===\n%s", self.stats.summary())
        logger.info(
            "Deduplicator: %s", self.deduplicator.stats_summary()
        )
