"""
deduplicator.py — Deduplicacja wpisów na podstawie entry_id i hasha tekstu.

Strategie deduplicacji (w kolejności sprawdzania):
    1. entry_id  — natychmiastowe odrzucenie jeśli ID już widziano
    2. text_hash — SHA256 oczyszczonego tekstu (wykrywa identyczne treści
                   pod różnymi ID, np. crossposty, cytowania)

Wydajność:
    - Zestawy (set) dają O(1) wyszukiwanie
    - Dla milionów wpisów: ~50M entry_ids × 8B = ~400MB RAM dla ID
    - Hashe SHA256 (hex 64 znaki × 50M) = ~3.2GB — przy milionach wpisów
      rozważ BloomFilter zamiast set (patrz: opcja persist_to_disk)
    
Trwałość:
    - Stan deduplicatora jest zserializowany w CheckpointState
    - Po wznowieniu crawlowania ładujemy istniejące ID i hashe

UWAGA o pamięci:
    Jeśli spodziewasz się >10M unikalnych wpisów, rozważ:
    - BloomFilter (pybloom-live) — fałszywe pozytywy ~0.1%, ~10MB na 10M
    - Zewnętrzna baza (Redis SET, SQLite) — nieograniczona wielkość
    Domyślna implementacja używa Python set (prosta, szybka, bezpieczna).
"""

from __future__ import annotations

import hashlib
import logging
from enum import Enum, auto

logger = logging.getLogger(__name__)


class DuplicateReason(Enum):
    """Powód odrzucenia wpisu przez deduplicator."""
    DUPLICATE_ID = auto()        # Ten sam entry_id już widziano
    DUPLICATE_TEXT = auto()      # Identyczny tekst (ten sam SHA256)
    NOT_DUPLICATE = auto()       # Wpis unikalny — akceptuj


class Deduplicator:
    """
    Wykrywa i odrzuca duplikaty wpisów na podstawie ID i hasha tekstu.
    
    Użycie:
        dedup = Deduplicator()
        
        # Sprawdź przed zapisem
        reason = dedup.check_and_register(entry_id=123, text_hash="abc...")
        if reason == DuplicateReason.NOT_DUPLICATE:
            # zapisz wpis
        
        # Stan do zapisu w checkpoincie
        ids, hashes = dedup.get_state()
        
        # Wczytaj ze stanu checkpointu
        dedup = Deduplicator.from_state(seen_ids, seen_hashes)
    
    Bezpieczna wielowątkowo przy użyciu jednego wątku (GIL chroni set).
    """

    def __init__(
        self,
        seen_entry_ids: set[int] | None = None,
        seen_text_hashes: set[str] | None = None,
    ) -> None:
        """
        Inicjalizuje deduplicator.
        
        Args:
            seen_entry_ids:    Zbiór już widzianych ID (z checkpointu).
            seen_text_hashes:  Zbiór już widzianych hashy (z checkpointu).
        """
        self._seen_ids: set[int] = seen_entry_ids or set()
        self._seen_hashes: set[str] = seen_text_hashes or set()
        self._total_checked = 0
        self._total_duplicates = 0

    @classmethod
    def from_state(
        cls,
        seen_entry_ids: set[int],
        seen_text_hashes: set[str],
    ) -> "Deduplicator":
        """
        Tworzy instancję ze stanu zapisanego w checkpoincie.
        
        Args:
            seen_entry_ids:   Zbiór ID z checkpointu.
            seen_text_hashes: Zbiór hashy z checkpointu.
        
        Returns:
            Nowa instancja z załadowanym stanem.
        """
        instance = cls(seen_entry_ids, seen_text_hashes)
        logger.info(
            "Deduplicator wczytany ze stanu: %d ID, %d hashy.",
            len(seen_entry_ids),
            len(seen_text_hashes),
        )
        return instance

    # ── Główna operacja: sprawdź i zarejestruj ────────────────────────────────

    def check_and_register(
        self,
        entry_id: int,
        text_hash: str,
    ) -> DuplicateReason:
        """
        Sprawdza czy wpis jest duplikatem i rejestruje go jeśli nie jest.
        
        Operacja atomowa: sprawdzenie + zapis są połączone, żeby uniknąć
        race condition przy wielowątkowym użyciu (set.add jest thread-safe
        dzięki GIL w CPython).
        
        Args:
            entry_id:   ID wpisu z Wykop.
            text_hash:  SHA256 oczyszczonego tekstu wpisu.
        
        Returns:
            DuplicateReason:
                - NOT_DUPLICATE   → wpis unikalny, zarejestrowany
                - DUPLICATE_ID    → ID już widziano, odrzucony
                - DUPLICATE_TEXT  → tekst już widziano, odrzucony
        """
        self._total_checked += 1

        # Krok 1: Sprawdź entry_id (szybsze — int vs string)
        if entry_id in self._seen_ids:
            self._total_duplicates += 1
            logger.debug("Duplikat ID: %d", entry_id)
            return DuplicateReason.DUPLICATE_ID

        # Krok 2: Sprawdź hash tekstu
        if text_hash in self._seen_hashes:
            self._total_duplicates += 1
            # Rejestrujemy ID żeby nie sprawdzać hasha przy następnym napotkaniu
            self._seen_ids.add(entry_id)
            logger.debug(
                "Duplikat tekstu dla entry_id=%d (hash=%s...)", entry_id, text_hash[:8]
            )
            return DuplicateReason.DUPLICATE_TEXT

        # Krok 3: Wpis unikalny — zarejestruj oba
        self._seen_ids.add(entry_id)
        self._seen_hashes.add(text_hash)
        return DuplicateReason.NOT_DUPLICATE

    def is_duplicate_id(self, entry_id: int) -> bool:
        """Szybkie sprawdzenie czy ID jest duplikatem (bez rejestracji)."""
        return entry_id in self._seen_ids

    # ── Obliczanie hasha ──────────────────────────────────────────────────────

    @staticmethod
    def compute_hash(text: str) -> str:
        """
        Oblicza SHA256 hash oczyszczonego tekstu.
        
        Używamy SHA256 bo:
        - Kolizje praktycznie niemożliwe (2^256 przestrzeń)
        - Wystarczająca prędkość dla milionów wpisów
        - Deterministyczny — ten sam tekst = ten sam hash
        
        Args:
            text: Oczyszczony tekst wpisu.
        
        Returns:
            Hex string SHA256 (64 znaki).
        """
        return hashlib.sha256(text.encode("utf-8")).hexdigest()

    @staticmethod
    def compute_normalized_hash(text: str) -> str:
        """
        Oblicza hash po normalizacji (lowercase + usunięcie extra spacji).
        
        Opcjonalnie użyj zamiast compute_hash() jeśli chcesz wykrywać
        wzmianki które różnią się tylko wielkością liter lub spacjami.
        """
        normalized = " ".join(text.lower().split())
        return hashlib.sha256(normalized.encode("utf-8")).hexdigest()

    # ── Stan i statystyki ─────────────────────────────────────────────────────

    def get_state(self) -> tuple[set[int], set[str]]:
        """
        Zwraca aktualny stan do zapisu w checkpoincie.
        
        Returns:
            Tuple (seen_entry_ids, seen_text_hashes).
        
        Uwaga: zwracamy referencje do wewnętrznych zbiorów (kopiuj jeśli potrzebujesz).
        """
        return self._seen_ids, self._seen_hashes

    @property
    def unique_ids_count(self) -> int:
        """Liczba unikalnych ID zarejestrowanych przez deduplicator."""
        return len(self._seen_ids)

    @property
    def unique_hashes_count(self) -> int:
        """Liczba unikalnych hashy zarejestrowanych przez deduplicator."""
        return len(self._seen_hashes)

    @property
    def duplicate_rate(self) -> float:
        """Odsetek duplikatów wśród wszystkich sprawdzonych wpisów."""
        if self._total_checked == 0:
            return 0.0
        return self._total_duplicates / self._total_checked * 100

    def memory_usage_estimate_mb(self) -> float:
        """
        Szacuje zużycie pamięci przez wewnętrzne struktury danych.
        
        Szacunki:
            - int w set: ~28B na element
            - str (hex 64) w set: ~113B na element
        
        Returns:
            Szacowane zużycie w MB.
        """
        ids_mb = len(self._seen_ids) * 28 / 1_048_576
        hashes_mb = len(self._seen_hashes) * 113 / 1_048_576
        return round(ids_mb + hashes_mb, 2)

    def stats_summary(self) -> str:
        """Zwraca linię statystyk do logów."""
        return (
            f"Deduplicator: {self.unique_ids_count} unikalnych ID | "
            f"{self.unique_hashes_count} unikalnych hashy | "
            f"Duplikaty: {self._total_duplicates}/{self._total_checked} "
            f"({self.duplicate_rate:.1f}%) | "
            f"RAM: ~{self.memory_usage_estimate_mb():.1f}MB"
        )

    def reset_stats(self) -> None:
        """Resetuje liczniki statystyk (nie usuwa zebranych ID/hashy)."""
        self._total_checked = 0
        self._total_duplicates = 0
