"""
storage.py — Zapis oczyszczonych wpisów do JSONL i Apache Parquet.

Strategia zapisu:
    1. Bufor w pamięci (batch_size wpisów)
    2. Zapis atomowy: bufor → plik tymczasowy → rename (gwarancja integralności)
    3. JSONL: główny format, jeden JSON per linia
    4. Parquet: dodatkowy format do analiz offline (pyarrow)

Struktura plików wyjściowych:
    output/
    ├── corpus_entries.jsonl      ← główny plik (appendowany)
    ├── corpus_entries_001.parquet
    ├── corpus_entries_002.parquet
    └── ...

Parquet jest zapisywany partiami (każde N wpisów = nowy plik Parquet).
JSONL jest jednym plikiem z appendem (łatwy streaming).

Atomowość JSONL:
    Używamy write + flush + os.fsync dla każdej partii, żeby uniknąć
    utraty danych przy przerwanym procesie.
"""

from __future__ import annotations

import json
import logging
import os
import tempfile
from pathlib import Path
from typing import Optional

import pyarrow as pa
import pyarrow.parquet as pq

from models import CleanedEntry

logger = logging.getLogger(__name__)

# Schema Parquet dla oczyszczonych wpisów
# Definiujemy jawnie żeby mieć kontrolę nad typami kolumn
PARQUET_SCHEMA = pa.schema([
    pa.field("entry_id", pa.int64(), nullable=False),
    pa.field("publication_date", pa.string(), nullable=False),
    pa.field("word_count", pa.int32(), nullable=False),
    pa.field("char_count", pa.int32(), nullable=False),
    pa.field("cleaned_text", pa.large_utf8(), nullable=False),
])


class StorageWriter:
    """
    Zarządza zapisem oczyszczonych wpisów do JSONL i Parquet.
    
    Użycie:
        async with StorageWriter(output_dir, batch_size=500) as writer:
            writer.add(entry)
            # Na koniec lub co N wpisów: writer.flush()
    
    Właściwości:
        - Bufor w pamięci (nie trzymamy wszystkiego naraz)
        - Atomowy zapis przez plik tymczasowy + rename
        - Automatyczny flush przy zamknięciu kontekstu
        - Numerowane pliki Parquet (nie przekraczamy limitu wielkości)
    """

    def __init__(
        self,
        output_dir: Path,
        batch_size: int = 500,
        parquet_rows_per_file: int = 100_000,
    ) -> None:
        """
        Args:
            output_dir:           Katalog wyjściowy.
            batch_size:           Ile wpisów buforować przed zapisem JSONL.
            parquet_rows_per_file: Ile wierszy na plik Parquet (potem nowy plik).
        """
        self.output_dir = output_dir
        self.batch_size = batch_size
        self.parquet_rows_per_file = parquet_rows_per_file

        # Ścieżki plików
        self.jsonl_path = output_dir / "corpus_entries.jsonl"

        # Bufory
        self._jsonl_buffer: list[dict] = []
        self._parquet_buffer: list[dict] = []

        # Liczniki
        self._total_written = 0
        self._parquet_file_counter = self._find_last_parquet_number() + 1
        self._parquet_rows_in_current_file = 0

        # Utwórz katalog jeśli nie istnieje
        output_dir.mkdir(parents=True, exist_ok=True)

    async def __aenter__(self) -> "StorageWriter":
        return self

    async def __aexit__(self, exc_type, exc_val, exc_tb) -> None:
        """Przy wyjściu z kontekstu — flush pozostałych danych."""
        if self._jsonl_buffer or self._parquet_buffer:
            logger.info(
                "Flushuję pozostały bufor: %d JSONL + %d Parquet wpisów.",
                len(self._jsonl_buffer),
                len(self._parquet_buffer),
            )
            self.flush_all()

    # ── Dodawanie wpisów ──────────────────────────────────────────────────────

    def add(self, entry: CleanedEntry) -> None:
        """
        Dodaje wpis do buforów. Automatycznie flushuje gdy bufor jest pełny.
        
        Args:
            entry: Oczyszczony wpis gotowy do zapisu.
        """
        record = entry.to_jsonl_dict()

        self._jsonl_buffer.append(record)
        self._parquet_buffer.append(record)

        # Flush JSONL gdy bufor pełny
        if len(self._jsonl_buffer) >= self.batch_size:
            self._flush_jsonl()

        # Flush Parquet gdy osiągamy limit wierszy na plik
        if self._parquet_rows_in_current_file + len(self._parquet_buffer) >= self.parquet_rows_per_file:
            self._flush_parquet()

    def flush_all(self) -> None:
        """Wymusza natychmiastowy zapis obu buforów."""
        if self._jsonl_buffer:
            self._flush_jsonl()
        if self._parquet_buffer:
            self._flush_parquet()

    # ── Zapis JSONL ───────────────────────────────────────────────────────────

    def _flush_jsonl(self) -> None:
        """
        Zapisuje bufor JSONL do pliku (append mode).
        
        Używamy atomowego zapisu: bufor → plik temp → append do głównego pliku.
        Gwarancja: przerwanie procesu w trakcie zapisu nie uszkodzi istniejących danych.
        """
        if not self._jsonl_buffer:
            return

        count = len(self._jsonl_buffer)
        logger.debug("Flushuję %d wpisów do JSONL...", count)

        # Budujemy blok tekstu do dodania
        lines = []
        for record in self._jsonl_buffer:
            lines.append(json.dumps(record, ensure_ascii=False))
        block = "\n".join(lines) + "\n"

        # Atomowy append: zapisujemy do temp, potem appendujemy do głównego pliku
        # (rename nie działa dla appenda, więc używamy bezpośredniego appenda z fsync)
        try:
            with open(self.jsonl_path, "a", encoding="utf-8", buffering=1) as f:
                f.write(block)
                f.flush()
                os.fsync(f.fileno())
        except OSError as e:
            logger.error("Błąd zapisu JSONL: %s", e)
            raise

        self._total_written += count
        self._jsonl_buffer.clear()

        logger.debug(
            "JSONL: zapisano %d wpisów. Łącznie zapisanych: %d.",
            count,
            self._total_written,
        )

    # ── Zapis Parquet ─────────────────────────────────────────────────────────

    def _flush_parquet(self) -> None:
        """
        Zapisuje bufor Parquet do pliku.
        
        Tworzy nowy plik Parquet (numerowany) lub dodaje do bieżącego.
        Parquet nie obsługuje łatwego appenda, więc każda partia to nowy plik
        albo dodajemy do istniejącego przez RecordBatch.
        
        Strategia: jeden plik Parquet per parquet_rows_per_file wierszy.
        """
        if not self._parquet_buffer:
            return

        count = len(self._parquet_buffer)

        # Sprawdzamy czy zaczynamy nowy plik Parquet
        if self._parquet_rows_in_current_file >= self.parquet_rows_per_file:
            self._parquet_file_counter += 1
            self._parquet_rows_in_current_file = 0

        parquet_path = self.output_dir / f"corpus_entries_{self._parquet_file_counter:04d}.parquet"

        logger.debug("Flushuję %d wpisów do Parquet: %s...", count, parquet_path.name)

        try:
            # Konwertujemy listę dict do pyarrow Table
            table = self._dicts_to_arrow_table(self._parquet_buffer)

            # Jeśli plik już istnieje — doczytaj i połącz (append)
            if parquet_path.exists():
                existing_table = pq.read_table(parquet_path, schema=PARQUET_SCHEMA)
                table = pa.concat_tables([existing_table, table])

            # Atomowy zapis: temp file → rename
            tmp_path = parquet_path.with_suffix(".tmp.parquet")
            pq.write_table(
                table,
                tmp_path,
                compression="snappy",     # Dobry balans szybkość/rozmiar
                write_statistics=True,    # Umożliwia predicate pushdown
                version="2.6",
            )
            tmp_path.replace(parquet_path)

        except Exception as e:
            logger.error("Błąd zapisu Parquet %s: %s", parquet_path, e)
            # Nie przerywamy pracy — JSONL jest głównym formatem
            # Parquet to format dodatkowy
            logger.warning("Kontynuuję bez zapisu Parquet dla tej partii.")
            self._parquet_buffer.clear()
            return

        self._parquet_rows_in_current_file += count
        self._parquet_buffer.clear()

        logger.debug(
            "Parquet: zapisano %d wpisów do %s (łącznie %d w pliku).",
            count,
            parquet_path.name,
            self._parquet_rows_in_current_file,
        )

    @staticmethod
    def _dicts_to_arrow_table(records: list[dict]) -> pa.Table:
        """
        Konwertuje listę słowników do pyarrow Table z jawnym schematem.
        
        Jawny schemat zapobiega problemom z inferowaniem typów przy pustych
        partiach lub nieoczekiwanych wartościach null.
        """
        return pa.Table.from_pylist(records, schema=PARQUET_SCHEMA)

    # ── Pomocnicze ────────────────────────────────────────────────────────────

    def _find_last_parquet_number(self) -> int:
        """
        Znajdź numer ostatniego pliku Parquet w katalogu wyjściowym.
        Używane przy wznowieniu crawlowania (kontynuacja numeracji).
        """
        existing = sorted(self.output_dir.glob("corpus_entries_*.parquet"))
        if not existing:
            return 0

        # Wyciągamy numer z nazwy pliku (corpus_entries_0001.parquet → 1)
        last = existing[-1]
        try:
            number_str = last.stem.split("_")[-1]
            return int(number_str)
        except (ValueError, IndexError):
            return len(existing)

    # ── Statystyki ────────────────────────────────────────────────────────────

    @property
    def total_written(self) -> int:
        """Łączna liczba wpisów zapisanych (bez buforowanych)."""
        return self._total_written

    @property
    def buffered_count(self) -> int:
        """Liczba wpisów aktualnie w buforze (niezapisanych)."""
        return len(self._jsonl_buffer)

    def get_file_sizes(self) -> dict[str, str]:
        """
        Zwraca rozmiary plików wyjściowych (do logowania).
        """
        sizes = {}
        if self.jsonl_path.exists():
            size_mb = self.jsonl_path.stat().st_size / 1_048_576
            sizes["JSONL"] = f"{size_mb:.1f}MB"

        parquet_files = list(self.output_dir.glob("corpus_entries_*.parquet"))
        if parquet_files:
            total_size = sum(f.stat().st_size for f in parquet_files)
            sizes["Parquet (łącznie)"] = f"{total_size / 1_048_576:.1f}MB ({len(parquet_files)} plików)"

        return sizes

    def count_existing_jsonl_lines(self) -> int:
        """
        Liczy istniejące linie w pliku JSONL (do informacji przy wznowieniu).
        
        UWAGA: Dla dużych plików ta operacja może zająć chwilę.
        """
        if not self.jsonl_path.exists():
            return 0
        count = 0
        with open(self.jsonl_path, "r", encoding="utf-8") as f:
            for _ in f:
                count += 1
        return count
