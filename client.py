"""
client.py — Klient HTTP do komunikacji z API Wykop v3.

Odpowiedzialności:
    - Autoryzacja app-only (APP_KEY + APP_SECRET → JWT token)
    - Automatyczne odświeżanie tokenu JWT
    - Pobieranie listy wpisów z paginacją
    - Obsługa błędów HTTP z retry (tenacity)
    - Kontrola tempa żądań (rate limiting)

Uwaga o autoryzacji:
    Używamy trybu "app-only" (bez konta użytkownika), który daje dostęp
    do odczytu publicznych danych. Wystarczy do crawlowania wpisów.
    Token JWT jest krótkotrwały — odświeżamy go proaktywnie.
"""

from __future__ import annotations

import asyncio
import logging
import math
import time
from typing import Optional

import httpx
from tenacity import (
    AsyncRetrying,
    retry_if_exception_type,
    stop_after_attempt,
    wait_exponential,
    before_sleep_log,
    RetryError,
)

from config import WykopConfig
from models import ApiResponse, PaginationMeta, RawEntry

logger = logging.getLogger(__name__)


# ── Wyjątki specyficzne dla klienta ───────────────────────────────────────────

class WykopAuthError(Exception):
    """Błąd autoryzacji — nie udało się uzyskać/odświeżyć tokenu JWT."""


class WykopRateLimitError(Exception):
    """Przekroczono limit zapytań do API (HTTP 429 lub 400 z limitem)."""


class WykopApiError(Exception):
    """Ogólny błąd API Wykop — nieoczekiwany kod odpowiedzi."""


class WykopNotFoundError(Exception):
    """Zasób nie istnieje (HTTP 404) — strona poza zakresem."""


# ── Główny klient ─────────────────────────────────────────────────────────────

class WykopClient:
    """
    Asynchroniczny klient HTTP dla API Wykop v3.
    
    Użycie:
        async with WykopClient(config) as client:
            await client.authenticate()
            response = await client.get_entries(page=1)
    
    Klient zarządza cyklem życia tokenu JWT i przestrzega limitów API.
    """

    # Margines czasu przed wygaśnięciem tokenu (odśwież 60s wcześniej)
    TOKEN_EXPIRY_BUFFER_SECONDS = 60

    def __init__(self, config: WykopConfig) -> None:
        self.config = config
        self._jwt_token: Optional[str] = None
        self._token_expires_at: float = 0.0  # Unix timestamp
        self._http: Optional[httpx.AsyncClient] = None
        self._last_request_time: float = 0.0

    async def __aenter__(self) -> "WykopClient":
        """Inicjalizuje klienta HTTP przy wejściu w kontekst."""
        self._http = httpx.AsyncClient(
            timeout=httpx.Timeout(self.config.request_timeout_seconds),
            headers={
                "Accept": "application/json",
                "Content-Type": "application/json",
                # User-Agent identyfikuje crawler — dobra praktyka
                "User-Agent": "WykopCorpusCrawler/1.0 (LLM Training Dataset)",
            },
            follow_redirects=True,
        )
        return self

    async def __aexit__(self, *args: object) -> None:
        """Zamyka klienta HTTP."""
        if self._http:
            await self._http.aclose()

    # ── Autoryzacja ────────────────────────────────────────────────────────────

    async def authenticate(self) -> None:
        """
        Autoryzacja app-only przez APP_KEY i APP_SECRET.
        
        Wysyła POST /auth z danymi aplikacji i zapisuje JWT token.
        Token jest krótkotrwały (kilkadziesiąt minut) — odświeżamy go
        proaktywnie przed każdym żądaniem.
        
        Raises:
            WykopAuthError: gdy autoryzacja się nie powiodła.
        """
        logger.info("Autoryzacja app-only z kluczem %s...", self.config.app_key[:8] + "***")

        payload = {
            "data": {
                "key": self.config.app_key,
                "secret": self.config.app_secret,
            }
        }

        try:
            assert self._http is not None, "Klient HTTP nie zainicjalizowany"
            response = await self._http.post(self.config.auth_url, json=payload)
            response.raise_for_status()
        except httpx.HTTPStatusError as e:
            raise WykopAuthError(
                f"Błąd autoryzacji HTTP {e.response.status_code}: {e.response.text}"
            ) from e
        except httpx.RequestError as e:
            raise WykopAuthError(f"Błąd połączenia przy autoryzacji: {e}") from e

        data = response.json()

        # Wyciągamy token z odpowiedzi
        token = (
            data.get("data", {}).get("token")
            or data.get("token")
        )
        if not token:
            raise WykopAuthError(
                f"Brak tokenu JWT w odpowiedzi autoryzacji: {data}"
            )

        self._jwt_token = token
        # Ustawiamy czas wygaśnięcia: zakładamy 30 minut (1800s) jeśli API nie podaje
        expires_in = data.get("data", {}).get("expires_in", 1800)
        self._token_expires_at = time.monotonic() + expires_in

        # Aktualizujemy nagłówek Authorization dla kolejnych żądań
        assert self._http is not None
        self._http.headers["Authorization"] = f"Bearer {self._jwt_token}"

        logger.info(
            "Autoryzacja zakończona sukcesem. Token ważny przez %ds.", expires_in
        )

    async def _ensure_authenticated(self) -> None:
        """
        Sprawdza ważność tokenu i odświeża go jeśli wygasł lub wygaśnie wkrótce.
        Wywoływane przed każdym żądaniem do API.
        """
        time_remaining = self._token_expires_at - time.monotonic()
        if (
            self._jwt_token is None
            or time_remaining < self.TOKEN_EXPIRY_BUFFER_SECONDS
        ):
            logger.debug(
                "Token wygasł lub wygaśnie za %ds — odświeżam...",
                max(0, int(time_remaining)),
            )
            await self.authenticate()

    # ── Rate limiting ──────────────────────────────────────────────────────────

    async def _rate_limit(self) -> None:
        """
        Kontroluje tempo żądań — czeka jeśli minęło za mało czasu
        od ostatniego żądania.
        
        Wykop nie dokumentuje limitów oficjalnie, ale community wskazuje
        na możliwość blokady przy zbyt szybkich żądaniach.
        """
        now = time.monotonic()
        elapsed = now - self._last_request_time
        wait_needed = self.config.request_delay_seconds - elapsed

        if wait_needed > 0:
            logger.debug("Rate limit: czekam %.2fs przed żądaniem.", wait_needed)
            await asyncio.sleep(wait_needed)

        self._last_request_time = time.monotonic()

    # ── Pobieranie wpisów ──────────────────────────────────────────────────────

    async def get_entries(self, page: int) -> ApiResponse:
        """
        Pobiera stronę wpisów z mikrobloga Wykop.
        
        Endpoint: GET /entries?sort=newest&page={page}&limit={limit}
        
        Strategia dla korpusu:
            - sort=newest: jedyna opcja dla paginacji numerycznej (niezalogowany)
            - Iterujemy od strony total_pages do 1 (od najstarszych do najnowszych)
        
        Args:
            page: Numer strony (1-based). Używamy total_pages → 1.
        
        Returns:
            ApiResponse z listą wpisów i metadanymi paginacji.
        
        Raises:
            WykopRateLimitError: gdy API zwraca kod 429 lub 400 z limitem.
            WykopNotFoundError: gdy strona nie istnieje (poza zakresem).
            WykopApiError: przy innych błędach HTTP.
        """
        await self._ensure_authenticated()
        await self._rate_limit()

        url = f"{self.config.base_url}/entries"
        params = {
            "sort": "newest",
            "page": page,
            "limit": self.config.page_limit,
        }

        try:
            async for attempt in AsyncRetrying(
                stop=stop_after_attempt(self.config.max_retries),
                wait=wait_exponential(
                    multiplier=1,
                    min=self.config.retry_min_wait_seconds,
                    max=self.config.retry_max_wait_seconds,
                ),
                retry=retry_if_exception_type(
                    (WykopRateLimitError, WykopApiError, httpx.RequestError)
                ),
                before_sleep=before_sleep_log(logger, logging.WARNING),
                reraise=True,
            ):
                with attempt:
                    response = await self._do_get(url, params)
                    return self._parse_response(response)

        except RetryError as e:
            raise WykopApiError(
                f"Przekroczono limit prób ({self.config.max_retries}) "
                f"dla strony {page}"
            ) from e

        # Nigdy nie dotrzemy tutaj, ale mypy tego wymaga
        raise WykopApiError(f"Nieoczekiwany stan dla strony {page}")

    async def _do_get(
        self, url: str, params: dict
    ) -> httpx.Response:
        """
        Wykonuje pojedyncze żądanie GET.
        Obsługuje odświeżanie tokenu przy HTTP 401/403.
        """
        assert self._http is not None

        try:
            response = await self._http.get(url, params=params)
        except httpx.TimeoutException as e:
            logger.warning("Timeout żądania do %s: %s", url, e)
            raise WykopApiError(f"Timeout: {e}") from e
        except httpx.RequestError as e:
            logger.warning("Błąd sieci dla %s: %s", url, e)
            raise

        # Obsługa kodów błędów HTTP
        if response.status_code == 200:
            return response

        elif response.status_code == 401:
            # Token wygasł — force refresh i ponów próbę
            logger.warning("HTTP 401 — token wygasł, odświeżam...")
            self._jwt_token = None  # Wymuś re-autoryzację
            await self._ensure_authenticated()
            raise WykopApiError("Token odświeżony — ponawiam żądanie")

        elif response.status_code == 403:
            logger.warning("HTTP 403 — brak dostępu do %s", url)
            raise WykopAuthError(f"HTTP 403: Brak dostępu. Sprawdź klucz API.")

        elif response.status_code == 404:
            raise WykopNotFoundError(f"HTTP 404: Strona/zasób nie istnieje: {url}")

        elif response.status_code == 429:
            retry_after = int(response.headers.get("Retry-After", 60))
            logger.warning(
                "HTTP 429 — rate limit. Czekam %ds...", retry_after
            )
            await asyncio.sleep(retry_after)
            raise WykopRateLimitError(f"Rate limit — czekałem {retry_after}s")

        elif response.status_code == 400:
            body = response.json() if response.content else {}
            # Wykop zwraca 400 przy przekroczeniu limitu zapytań
            if "limit" in str(body).lower():
                logger.warning("HTTP 400 z limitem zapytań: %s", body)
                await asyncio.sleep(30)
                raise WykopRateLimitError(f"Limit zapytań (HTTP 400): {body}")
            raise WykopApiError(f"HTTP 400: {body}")

        elif response.status_code >= 500:
            logger.warning("HTTP %d — błąd serwera Wykop", response.status_code)
            raise WykopApiError(
                f"HTTP {response.status_code}: Błąd serwera"
            )

        else:
            raise WykopApiError(
                f"Nieoczekiwany HTTP {response.status_code}: {response.text[:200]}"
            )

    def _parse_response(self, response: httpx.Response) -> ApiResponse:
        """
        Parsuje odpowiedź HTTP do modelu ApiResponse.
        
        Obsługuje różne warianty struktury odpowiedzi Wykop API.
        """
        try:
            raw = response.json()
        except Exception as e:
            raise WykopApiError(
                f"Błąd parsowania JSON: {e}. Odpowiedź: {response.text[:200]}"
            ) from e

        # Struktura: {"data": [...], "pagination": {...}}
        api_response = ApiResponse.model_validate(raw)

        logger.debug(
            "Pobrano %d wpisów. Paginacja: strona %d/%d (łącznie %d wpisów).",
            len(api_response.data),
            api_response.pagination.current_page if api_response.pagination else 0,
            api_response.pagination.total_pages if api_response.pagination else 0,
            api_response.pagination.total if api_response.pagination else 0,
        )

        return api_response

    async def get_total_pages(self) -> tuple[int, int]:
        """
        Pobiera pierwszą stronę aby ustalić total_pages i total.
        
        Returns:
            Tuple (total_pages, total_entries).
        
        Wywołaj to przed główną pętlą crawlowania.
        """
        logger.info("Pobieranie metadanych paginacji (strona 1)...")
        response = await self.get_entries(page=1)

        if not response.pagination:
            raise WykopApiError("Brak metadanych paginacji w odpowiedzi API")

        total = response.pagination.total
        total_pages = math.ceil(response.pagination.total / response.pagination.per_page)

        logger.info(
            "Łącznie %d wpisów na %d stronach (%.0f wpisów/stronę).",
            total,
            total_pages,
            response.pagination.per_page,
        )

        return total_pages, total

    def parse_raw_entries(self, api_response: ApiResponse) -> list[RawEntry]:
        """
        Konwertuje surowe dane z odpowiedzi API do modeli RawEntry.
        Pomija wpisy bez treści lub z nieprawidłową strukturą.
        """
        entries = []
        for raw in api_response.data:
            try:
                entry = RawEntry.model_validate(raw)
                if entry.content and entry.content.strip():
                    entries.append(entry)
                else:
                    logger.debug("Pomijam wpis %s — brak treści.", raw.get("id"))
            except Exception as e:
                logger.debug("Błąd parsowania wpisu %s: %s", raw.get("id"), e)

        return entries
