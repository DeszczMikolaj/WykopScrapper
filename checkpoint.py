"""
checkpoint.py — Zarządzanie stanem crawlera (checkpointy + wznowienie).

Checkpointy umożliwiają wznowienie crawlowania po:
    - Błędzie sieci / awarii API
    - Zamknięciu procesu (Ctrl+C)
    - Restarcie serwera
    - Przekroczeniu pamięci RAM

Format: JSON (czytelny dla człowieka, łatwy do debugowania)
Lokalizacja: checkpoints/crawler_state.json

Strategia zapisu:
    - Atomowy zapis: stan → plik temp → rename
    - Backup poprzedniego checkpointu (checkpoints/crawler_state.json.bak)
    - Checkpoint co N stron (konfigurowalny)

Zawartość checkpointu:
    - last_processed_page  — ostatnia przetworzona strona
    - total_pages          — łączna liczba stron
    - total_entries_saved  — liczba zapisanych wpisów
    - seen_entry_ids       — lista przetworzonych ID (do deduplicacji)
    - seen_text_hashes     — lista hashy tekstów (do deduplicacji)
    - timestamps           — kiedy zaczęto / kiedy ostatnio zapisano

UWAGA o pamięci checkpointu:
    Przy milionach wpisów seen_entry_ids i seen_text_hashes mogą być duże.
    10M ID × ~10 cyfr = ~100MB w JSON. Rozważ:
    1. Oddzielny plik dla ID (jeden ID per linia, binarny format)
    2. SQLite dla deduplicacji przy bardzo dużych zbiorach
"""

from __future__ import annotations

import json
import logging
import os
from datetime import datetime
from pathlib import Path
from typing import Optional

from models import CheckpointState

logger = logging.getLogger(__name__)

# Nazwa pliku checkpointu
CHECKPOINT_FILENAME = "crawler_state.json"
CHECKPOINT_BACKUP_FILENAME = "crawler_state.json.bak"


class CheckpointManager:
    """
    Zarządza zapisem i odczytem stanu crawlera.
    
    Użycie:
        manager = CheckpointManager(checkpoint_dir)
        
        # Wczytaj istniejący lub utwórz nowy stan
        state = manager.load_or_create()
        
        # Aktualizuj i zapisuj co N stron
        state.last_processed_page = current_page
        manager.save(state)
        
        # Sprawdź czy należy zapisać checkpoint
        if manager.should_checkpoint(page, every_n=50):
            manager.save(state)
    """

    def __init__(self, checkpoint_dir: Path) -> None:
        self.checkpoint_dir = checkpoint_dir
        self.checkpoint_path = checkpoint_dir / CHECKPOINT_FILENAME
        self.backup_path = checkpoint_dir / CHECKPOINT_BACKUP_FILENAME

        checkpoint_dir.mkdir(parents=True, exist_ok=True)
        self._save_count = 0

    def load_or_create(self) -> CheckpointState:
        """
        Wczytuje istniejący checkpoint lub tworzy nowy stan początkowy.
        
        Returns:
            CheckpointState z załadowanym lub świeżym stanem.
        """
        if self.checkpoint_path.exists():
            state = self._load()
            if state:
                logger.info(
                    "Wczytano checkpoint: strona %d/%d, %d wpisów zapisanych.",
                    state.last_processed_page,
                    state.total_pages,
                    state.total_entries_saved,
                )
                return state
            else:
                logger.warning(
                    "Checkpoint uszkodzony — próbuję backup: %s",
                    self.backup_path,
                )
                backup_state = self._load_backup()
                if backup_state:
                    logger.info("Wczytano backup checkpointu.")
                    return backup_state

        logger.info("Brak checkpointu — zaczynam od nowa.")
        return CheckpointState()

    def save(self, state: CheckpointState) -> None:
        """
        Atomowo zapisuje stan checkpointu.
        
        Strategia: zapisujemy do pliku tymczasowego, robimy backup
        poprzedniego checkpointu, potem atomowe rename.
        
        Args:
            state: Aktualny stan do zapisu.
        """
        state.touch()  # Aktualizuj timestamp

        # Serializacja — konwertujemy set → list dla JSON
        data = {
            "last_processed_page": state.last_processed_page,
            "total_pages": state.total_pages,
            "total_entries_saved": state.total_entries_saved,
            "total_entries_rejected": state.total_entries_rejected,
            "seen_entry_ids": sorted(list(state.seen_entry_ids)),
            "seen_text_hashes": sorted(list(state.seen_text_hashes)),
            "started_at": state.started_at,
            "updated_at": state.updated_at,
            # Metadane (dla debugowania)
            "_meta": {
                "save_count": self._save_count + 1,
                "seen_ids_count": len(state.seen_entry_ids),
                "seen_hashes_count": len(state.seen_text_hashes),
            },
        }

        tmp_path = self.checkpoint_path.with_suffix(".tmp.json")

        try:
            # Krok 1: Zapisz do pliku tymczasowego
            with open(tmp_path, "w", encoding="utf-8") as f:
                json.dump(data, f, ensure_ascii=False, indent=2)
                f.flush()
                os.fsync(f.fileno())

            # Krok 2: Backup poprzedniego checkpointu
            if self.checkpoint_path.exists():
                import shutil
                shutil.copy2(self.checkpoint_path, self.backup_path)

            # Krok 3: Atomowe rename (na tym samym filesystem)
            tmp_path.replace(self.checkpoint_path)

            self._save_count += 1
            logger.debug(
                "Checkpoint #%d zapisany: strona %d/%d, %d wpisów.",
                self._save_count,
                state.last_processed_page,
                state.total_pages,
                state.total_entries_saved,
            )

        except OSError as e:
            logger.error("Błąd zapisu checkpointu: %s", e)
            # Spróbuj wyczyścić temp file
            if tmp_path.exists():
                try:
                    tmp_path.unlink()
                except OSError:
                    pass
            raise

    def should_checkpoint(self, page: int, every_n: int) -> bool:
        """
        Sprawdza czy należy zapisać checkpoint dla bieżącej strony.
        
        Args:
            page:    Numer bieżącej strony (malejąco od total_pages).
            every_n: Co ile stron zapisywać checkpoint.
        
        Returns:
            True jeśli należy zapisać checkpoint.
        """
        # Checkpoint przy pierwszej stronie, ostatniej, i co every_n
        return page % every_n == 0

    def delete(self) -> None:
        """Usuwa pliki checkpointu (używane po zakończeniu crawlowania)."""
        for path in (self.checkpoint_path, self.backup_path):
            if path.exists():
                path.unlink()
                logger.info("Usunięto: %s", path)

    def exists(self) -> bool:
        """Zwraca True jeśli istnieje plik checkpointu."""
        return self.checkpoint_path.exists()

    # ── Prywatne metody ────────────────────────────────────────────────────────

    def _load(self) -> Optional[CheckpointState]:
        """
        Wczytuje i waliduje checkpoint z pliku JSON.
        
        Returns:
            CheckpointState lub None jeśli plik jest uszkodzony.
        """
        try:
            with open(self.checkpoint_path, "r", encoding="utf-8") as f:
                data = json.load(f)

            # Konwertujemy list → set (JSON nie obsługuje set)
            state = CheckpointState(
                last_processed_page=data["last_processed_page"],
                total_pages=data["total_pages"],
                total_entries_saved=data.get("total_entries_saved", 0),
                total_entries_rejected=data.get("total_entries_rejected", 0),
                seen_entry_ids=set(data.get("seen_entry_ids", [])),
                seen_text_hashes=set(data.get("seen_text_hashes", [])),
                started_at=data.get("started_at", datetime.utcnow().isoformat()),
                updated_at=data.get("updated_at", datetime.utcnow().isoformat()),
            )

            return state

        except json.JSONDecodeError as e:
            logger.error("Błąd parsowania JSON checkpointu: %s", e)
            return None
        except KeyError as e:
            logger.error("Brakujący klucz w checkpoincie: %s", e)
            return None
        except Exception as e:
            logger.error("Nieoczekiwany błąd wczytywania checkpointu: %s", e)
            return None

    def _load_backup(self) -> Optional[CheckpointState]:
        """Wczytuje backup checkpointu."""
        if not self.backup_path.exists():
            return None
        # Tymczasowo podmień ścieżkę
        original_path = self.checkpoint_path
        self.checkpoint_path = self.backup_path
        state = self._load()
        self.checkpoint_path = original_path
        return state

    def get_info(self) -> dict:
        """Zwraca informacje o checkpoincie (do logowania)."""
        if not self.checkpoint_path.exists():
            return {"exists": False}

        size_kb = self.checkpoint_path.stat().st_size / 1024
        mtime = datetime.fromtimestamp(
            self.checkpoint_path.stat().st_mtime
        ).isoformat()

        return {
            "exists": True,
            "path": str(self.checkpoint_path),
            "size_kb": round(size_kb, 1),
            "last_modified": mtime,
            "save_count": self._save_count,
        }
