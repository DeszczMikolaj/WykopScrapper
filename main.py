"""
main.py — Główny punkt wejścia pipeline'u do budowy korpusu Wykop.

Uruchomienie:
    python main.py

Zmienne środowiskowe (wymagane):
    WYKOP_APP_KEY    — klucz aplikacji z dev.wykop.pl
    WYKOP_APP_SECRET — sekret aplikacji z dev.wykop.pl

Opcjonalne (z wartościami domyślnymi):
    WYKOP_OUTPUT_DIR         = "output"
    WYKOP_CHECKPOINT_DIR     = "checkpoints"
    WYKOP_LOG_DIR            = "logs"
    WYKOP_MIN_WORDS          = 200
    WYKOP_MIN_CHARS          = 1000
    WYKOP_MAX_NOISE_RATIO    = 0.30
    WYKOP_BATCH_SIZE         = 500
    WYKOP_REQUEST_DELAY      = 0.5
    WYKOP_CHECKPOINT_INTERVAL= 50
    WYKOP_LOG_LEVEL          = "INFO"

Architektura pipeline'u:
    ┌─────────────┐    ┌──────────┐    ┌────────────┐    ┌──────────────┐
    │ WykopClient │───▶│ Extractor│───▶│ Deduplicat.│───▶│StorageWriter │
    │  (HTTP API) │    │(Cleaner) │    │(ID + Hash) │    │(JSONL+Parq.) │
    └─────────────┘    └──────────┘    └────────────┘    └──────────────┘
           │                                                      │
           ▼                                                      ▼
    ┌─────────────┐                                    ┌──────────────────┐
    │ Checkpoint  │◀──────────── co N stron ──────────▶│   output/        │
    │  Manager    │                                    │   corpus.jsonl   │
    └─────────────┘                                    │   corpus.parquet │
                                                       └──────────────────┘

Strategia paginacji:
    - Pierwsze żądanie: pobieramy total_pages
    - Iterujemy: total_pages → 1 (od najstarszych do najnowszych)
    - Checkpoint: zapisujemy last_processed_page co N stron
    - Wznowienie: zaczynamy od last_processed_page - 1
"""

from __future__ import annotations

import asyncio
import logging
import signal
import sys
import time
from datetime import datetime
from pathlib import Path
from typing import Optional

from checkpoint import CheckpointManager
from cleaner import TextCleaner
from client import WykopClient, WykopApiError, WykopNotFoundError
from config import get_settings
from deduplicator import Deduplicator
from extractor import EntryExtractor
from models import CheckpointState, CrawlStats
from storage import StorageWriter

# ── Konfiguracja logowania ─────────────────────────────────────────────────────

def setup_logging(log_dir: Path, log_level: str = "INFO") -> None:
    """
    Konfiguruje logowanie do pliku i konsoli.
    
    Format: timestamp | level | moduł | wiadomość
    """
    log_dir.mkdir(parents=True, exist_ok=True)
    log_file = log_dir / f"crawler_{datetime.utcnow().strftime('%Y%m%d_%H%M%S')}.log"

    level = getattr(logging, log_level.upper(), logging.INFO)

    formatter = logging.Formatter(
        fmt="%(asctime)s | %(levelname)-8s | %(name)-20s | %(message)s",
        datefmt="%Y-%m-%d %H:%M:%S",
    )

    # Handler do pliku
    file_handler = logging.FileHandler(log_file, encoding="utf-8")
    file_handler.setLevel(logging.DEBUG)  # Do pliku: wszystko
    file_handler.setFormatter(formatter)

    # Handler do konsoli
    console_handler = logging.StreamHandler(sys.stdout)
    console_handler.setLevel(level)
    console_handler.setFormatter(formatter)

    # Root logger
    root_logger = logging.getLogger()
    root_logger.setLevel(logging.DEBUG)
    root_logger.addHandler(file_handler)
    root_logger.addHandler(console_handler)

    # Wyciszamy zbyt gadatliwe biblioteki
    logging.getLogger("httpx").setLevel(logging.WARNING)
    logging.getLogger("httpcore").setLevel(logging.WARNING)
    logging.getLogger("tenacity").setLevel(logging.WARNING)

    logging.getLogger(__name__).info("Logowanie skonfigurowane: %s", log_file)


# ── Główny pipeline ────────────────────────────────────────────────────────────

class WykopCorpusCrawler:
    """
    Główna klasa orchestrująca pipeline budowy korpusu.
    
    Koordynuje wszystkie moduły:
        - WykopClient: pobieranie danych z API
        - EntryExtractor: czyszczenie i filtrowanie
        - StorageWriter: zapis do JSONL/Parquet
        - CheckpointManager: stan wznowienia
    """

    def __init__(self) -> None:
        self.config = get_settings()
        self.config.ensure_dirs()
        self.logger = logging.getLogger(self.__class__.__name__)
        self._shutdown_requested = False

    def run(self) -> None:
        """Punkt wejścia — uruchamia asynchroniczny pipeline."""
        asyncio.run(self._run_async())

    async def _run_async(self) -> None:
        """Asynchroniczny pipeline crawlowania."""

        # Obsługa Ctrl+C: graceful shutdown (dokończ bieżącą stronę + checkpoint)
        self._setup_signal_handlers()

        self.logger.info("=" * 60)
        self.logger.info("WYKOP CORPUS CRAWLER — start")
        self.logger.info("=" * 60)
        self.logger.info("Output: %s", self.config.output_dir.absolute())
        self.logger.info("Checkpoint: %s", self.config.checkpoint_dir.absolute())

        # Wczytaj lub utwórz stan checkpointu
        checkpoint_manager = CheckpointManager(self.config.checkpoint_dir)
        state = checkpoint_manager.load_or_create()

        # Inicjalizuj komponenty z załadowanym stanem
        deduplicator = Deduplicator.from_state(
            state.seen_entry_ids,
            state.seen_text_hashes,
        )
        cleaner = TextCleaner()
        extractor = EntryExtractor(
            cleaner=cleaner,
            deduplicator=deduplicator,
            min_word_count=self.config.min_word_count,
            min_char_count=self.config.min_char_count,
            max_noise_ratio=self.config.max_noise_ratio,
        )

        stats = CrawlStats()

        async with WykopClient(self.config) as client:
            # Autoryzacja app-only
            await client.authenticate()

            # Ustal total_pages jeśli nie ma w checkpoincie
            if state.total_pages == 0:
                total_pages, total_entries = await client.get_total_pages()
                state.total_pages = total_pages
                self.logger.info(
                    "Łącznie do przetworzenia: %d stron, ~%d wpisów",
                    total_pages,
                    total_entries,
                )
            else:
                self.logger.info(
                    "Wznawianie od strony %d (z %d), już zapisano: %d wpisów",
                    state.next_page_to_process,
                    state.total_pages,
                    state.total_entries_saved,
                )

            # Otwórz StorageWriter (kontekst — auto-flush przy zamknięciu)
            async with StorageWriter(
                output_dir=self.config.output_dir,
                batch_size=self.config.batch_size,
            ) as writer:

                # ── Główna pętla crawlowania ────────────────────────────────
                # Iterujemy od total_pages do 1 (od najstarszych do najnowszych)
                current_page = state.next_page_to_process

                while current_page >= 1 and not self._shutdown_requested:
                    page_start = time.monotonic()

                    try:
                        # Pobierz stronę wpisów
                        api_response = await client.get_entries(page=current_page)

                        # Sprawdź czy strona nie jest pusta
                        if not api_response.data:
                            self.logger.warning(
                                "Strona %d zwróciła puste dane — kończę.",
                                current_page,
                            )
                            break

                        # Parsuj surowe wpisy
                        raw_entries = client.parse_raw_entries(api_response)
                        stats.entries_fetched += len(raw_entries)

                        # Przetwórz i filtruj wpisy
                        accepted_entries = extractor.process_batch(raw_entries)
                        stats.entries_saved += len(accepted_entries)
                        stats.entries_rejected_quality += (
                            len(raw_entries) - len(accepted_entries)
                        )

                        # Zapisz zaakceptowane wpisy
                        for entry in accepted_entries:
                            writer.add(entry)

                        # Aktualizuj stan
                        state.last_processed_page = current_page
                        state.total_entries_saved += len(accepted_entries)

                        ids, hashes = extractor.get_deduplicator_state()
                        state.seen_entry_ids = ids
                        state.seen_text_hashes = hashes

                        stats.pages_processed += 1
                        stats.pages_remaining = current_page - 1

                        page_time = time.monotonic() - page_start

                        # Logowanie postępu
                        self._log_progress(
                            state, stats, current_page, len(accepted_entries), page_time
                        )

                        # Checkpoint co N stron
                        if checkpoint_manager.should_checkpoint(
                            current_page, self.config.checkpoint_every_n_pages
                        ):
                            writer.flush_all()  # Zapisz bufor przed checkpointem
                            checkpoint_manager.save(state)
                            self.logger.info(
                                "✓ Checkpoint zapisany: strona %d", current_page
                            )

                    except WykopNotFoundError:
                        self.logger.warning(
                            "Strona %d nie istnieje — pomijam.", current_page
                        )
                        current_page -= 1
                        continue

                    except WykopApiError as e:
                        self.logger.error(
                            "Błąd API na stronie %d: %s — pomijam stronę.",
                            current_page,
                            e,
                        )
                        stats.errors_api += 1
                        current_page -= 1
                        continue

                    except KeyboardInterrupt:
                        self.logger.info("Otrzymano Ctrl+C — kończę gracefully...")
                        self._shutdown_requested = True
                        break

                    # Przejdź do następnej strony (malejąco)
                    current_page -= 1

                # ── Koniec pętli ────────────────────────────────────────────

                # Zapisz bufor + ostateczny checkpoint
                writer.flush_all()
                checkpoint_manager.save(state)

                # Podsumowanie sesji
                self._print_summary(state, stats, writer, checkpoint_manager)

                # Jeśli zakończono całkowicie (nie przerwano) — usuń checkpoint
                if state.is_complete and not self._shutdown_requested:
                    self.logger.info(
                        "Crawlowanie zakończone! Usuwam checkpoint..."
                    )
                    checkpoint_manager.delete()

    # ── Logowanie i raportowanie ───────────────────────────────────────────────

    def _log_progress(
        self,
        state: CheckpointState,
        stats: CrawlStats,
        current_page: int,
        accepted_count: int,
        page_time: float,
    ) -> None:
        """Loguje postęp co skonfigurowaną liczbę wpisów."""
        # Zawsze loguj strony z przyjętymi wpisami lub co 10 stron
        should_log = (
            accepted_count > 0
            or stats.pages_processed % 10 == 0
        )

        if not should_log:
            return

        progress_pct = (
            (state.total_pages - current_page + 1) / state.total_pages * 100
            if state.total_pages > 0 else 0
        )

        self.logger.info(
            "Strona %d/%d [%.1f%%] | Przyjęto: %d | %.2fs | %s",
            state.total_pages - current_page + 1,
            state.total_pages,
            progress_pct,
            accepted_count,
            page_time,
            stats.summary_line(),
        )

    def _print_summary(
        self,
        state: CheckpointState,
        stats: CrawlStats,
        writer: StorageWriter,
        checkpoint_manager: CheckpointManager,
    ) -> None:
        """Wyświetla końcowe podsumowanie sesji."""
        elapsed = (datetime.utcnow() - stats.session_start).total_seconds()
        hours = int(elapsed // 3600)
        minutes = int((elapsed % 3600) // 60)
        seconds = int(elapsed % 60)

        self.logger.info("")
        self.logger.info("=" * 60)
        self.logger.info("PODSUMOWANIE SESJI")
        self.logger.info("=" * 60)
        self.logger.info("Czas sesji:         %dh %dm %ds", hours, minutes, seconds)
        self.logger.info("Strony przetworzone: %d / %d", stats.pages_processed, state.total_pages)
        self.logger.info("Wpisy pobrane:       %d", stats.entries_fetched)
        self.logger.info("Wpisy zapisane:      %d", stats.entries_saved)
        self.logger.info("Wpisy odrzucone:     %d", stats.entries_rejected_quality)
        self.logger.info("Błędy API:           %d", stats.errors_api)
        self.logger.info("Wskaźnik akceptacji: %.1f%%", stats.acceptance_rate)
        self.logger.info("")

        file_sizes = writer.get_file_sizes()
        for fmt, size in file_sizes.items():
            self.logger.info("Rozmiar %s: %s", fmt, size)

        self.logger.info("=" * 60)

    def _setup_signal_handlers(self) -> None:
        """Konfiguruje obsługę sygnałów dla graceful shutdown."""
        def handle_shutdown(signum, frame):
            self.logger.info(
                "Otrzymano sygnał %d — kończę po bieżącej stronie...", signum
            )
            self._shutdown_requested = True

        signal.signal(signal.SIGINT, handle_shutdown)
        signal.signal(signal.SIGTERM, handle_shutdown)


# ── Punkt wejścia ──────────────────────────────────────────────────────────────

def main() -> None:
    """
    Główna funkcja — konfiguruje logowanie i uruchamia crawler.
    
    Przykład uruchomienia:
        # Z plikiem .env:
        python main.py
        
        # Bez pliku .env (zmienne środowiskowe):
        WYKOP_APP_KEY=xxx WYKOP_APP_SECRET=yyy python main.py
    """
    # Wstępna konfiguracja logowania (bez config — jeszcze nie załadowaliśmy)
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s | %(levelname)-8s | %(message)s",
        datefmt="%H:%M:%S",
    )
    logger = logging.getLogger(__name__)

    try:
        # Załaduj config i skonfiguruj pełne logowanie
        from config import get_settings
        config = get_settings()
        setup_logging(config.log_dir, config.log_level)

        logger.info("Konfiguracja załadowana. Klucz API: %s...", config.app_key[:8])
        logger.info(
            "Parametry: min_words=%d, min_chars=%d, noise_max=%.2f",
            config.min_word_count,
            config.min_char_count,
            config.max_noise_ratio,
        )

    except Exception as e:
        logger.error("Błąd ładowania konfiguracji: %s", e)
        logger.error(
            "Upewnij się że plik .env istnieje lub zmienne środowiskowe "
            "WYKOP_APP_KEY i WYKOP_APP_SECRET są ustawione."
        )
        sys.exit(1)

    # Uruchom crawler
    crawler = WykopCorpusCrawler()
    try:
        crawler.run()
    except Exception as e:
        logger.critical("Nieoczekiwany błąd krytyczny: %s", e, exc_info=True)
        sys.exit(1)


if __name__ == "__main__":
    main()
