"""
cleaner.py — Czyszczenie i normalizacja tekstu wpisów z Wykop.

Pipeline czyszczenia (w kolejności):
    1.  Dekodowanie encji HTML     → &amp; → &, &lt; → <, etc.
    2.  Usunięcie tagów HTML       → <b>tekst</b> → tekst
    3.  Usunięcie linków URL       → https://... → (usunięte)
    4.  Usunięcie wzmianek         → @username → (usunięte)
    5.  Normalizacja hashtagów     → #tag → tag (zachowujemy tekst)
    6.  Usunięcie emoji i symboli  → 🔥 → (usunięte)
    7.  Usunięcie markdown         → **bold** → bold, _italic_ → italic
    8.  Normalizacja białych znaków → \n\n\n → \n\n
    9.  Trim (przycięcie)          → usuwamy wiodące/końcowe białe znaki

Filozofia:
    - Zachowujemy naturalne zdania — nie usuwamy interpunkcji
    - Zachowujemy polskie znaki diakrytyczne (ą, ę, ó, etc.)
    - Nie stosujemy stemmingu ani lematyzacji
    - Hashtagi: usuwamy symbol #, zachowujemy tekst (wartość semantyczna)
    - Wzmianki: usuwamy całkowicie (nie wnoszą treści do korpusu)
"""

from __future__ import annotations

import html
import logging
import re
import unicodedata
from dataclasses import dataclass
from typing import Optional

logger = logging.getLogger(__name__)


# ══════════════════════════════════════════════════════════════════════════════
# Skompilowane wyrażenia regularne (kompilujemy raz dla wydajności)
# ══════════════════════════════════════════════════════════════════════════════

# URL: http/https/ftp z domeną i opcjonalną ścieżką
_RE_URL = re.compile(
    r"https?://[^\s<>\"'{}\[\]|\\^`]+"
    r"|ftp://[^\s<>\"'{}\[\]|\\^`]+"
    r"|www\.[^\s<>\"'{}\[\]|\\^`]+",
    re.IGNORECASE,
)

# Wzmianki użytkowników: @username (alfanumeryczne + _ + -)
_RE_MENTION = re.compile(r"@[\w\-]+", re.UNICODE)

# Hashtagi: #tag → zachowujemy tekst po #
# Wykop może mieć hashtagi złożone z liter/cyfr/podkreślenia
_RE_HASHTAG = re.compile(r"#([\wąćęłńóśźżĄĆĘŁŃÓŚŹŻ]+)", re.UNICODE)

# Tagi HTML: <br>, <b>, <i>, <p>, <div>, etc.
_RE_HTML_TAGS = re.compile(r"<[^>]+>", re.DOTALL)

# Markdown: **bold**, __bold__, *italic*, _italic_, ~~strike~~, `code`
_RE_MD_BOLD = re.compile(r"\*\*(.+?)\*\*|__(.+?)__", re.DOTALL)
_RE_MD_ITALIC = re.compile(r"\*(.+?)\*|_(.+?)_", re.DOTALL)
_RE_MD_STRIKE = re.compile(r"~~(.+?)~~", re.DOTALL)
_RE_MD_CODE_BLOCK = re.compile(r"```[\s\S]+?```", re.DOTALL)
_RE_MD_INLINE_CODE = re.compile(r"`(.+?)`")
_RE_MD_HEADER = re.compile(r"^#{1,6}\s+", re.MULTILINE)
_RE_MD_BLOCKQUOTE = re.compile(r"^>\s*", re.MULTILINE)
_RE_MD_HR = re.compile(r"^[-*_]{3,}\s*$", re.MULTILINE)
_RE_MD_LINK = re.compile(r"\[([^\]]+)\]\([^)]+\)")  # [tekst](url)
_RE_MD_IMAGE = re.compile(r"!\[([^\]]*)\]\([^)]+\)")  # ![alt](url)
_RE_MD_LIST = re.compile(r"^[\s]*[-*+]\s+|^[\s]*\d+\.\s+", re.MULTILINE)

# Wielokrotne spacje (ale nie nowe linie)
_RE_MULTI_SPACE = re.compile(r"[^\S\n]+")

# Wielokrotne nowe linie → max 2 (jeden akapit)
_RE_MULTI_NEWLINE = re.compile(r"\n{3,}")

# Znaki kontrolne (oprócz \n, \r, \t)
_RE_CONTROL_CHARS = re.compile(r"[\x00-\x08\x0B\x0C\x0E-\x1F\x7F]")

# Detekcja "szumu" do obliczenia noise ratio
# Liczymy ile tokenów (słów) wygląda jak URL/tag/wzmianka
_RE_NOISE_TOKEN = re.compile(
    r"https?://\S+|www\.\S+|@\S+|#\S+",
    re.IGNORECASE,
)


# ══════════════════════════════════════════════════════════════════════════════
# Dataclass wyników czyszczenia
# ══════════════════════════════════════════════════════════════════════════════

@dataclass
class CleaningResult:
    """Wynik procesu czyszczenia tekstu."""

    cleaned_text: str
    word_count: int
    char_count: int
    noise_ratio: float          # Stosunek tokenów-szumu do wszystkich tokenów
    original_length: int        # Długość oryginału (do statystyk)
    is_empty: bool              # True jeśli po czyszczeniu tekst jest pusty


# ══════════════════════════════════════════════════════════════════════════════
# Główna klasa czyszcząca
# ══════════════════════════════════════════════════════════════════════════════

class TextCleaner:
    """
    Oczyszcza tekst wpisów z Wykop do postaci gotowej do trenowania LLM.
    
    Użycie:
        cleaner = TextCleaner()
        result = cleaner.clean("Tekst wpisu z @wzmianką i #hashtagiem")
        print(result.cleaned_text)  # "Tekst wpisu z i hashtagiem"
    
    Instancja jest bezstanowa — można jej używać wielowątkowo.
    """

    def clean(self, text: str) -> CleaningResult:
        """
        Oczyszcza tekst wpisu.
        
        Args:
            text: Surowy tekst z API Wykop (może zawierać HTML, markdown, emoji).
        
        Returns:
            CleaningResult z oczyszczonym tekstem i statystykami.
        """
        original_length = len(text)

        # Obliczamy noise ratio PRZED czyszczeniem (na surowym tekście)
        noise_ratio = self._calculate_noise_ratio(text)

        # Pipeline czyszczenia
        cleaned = text
        cleaned = self._decode_html_entities(cleaned)
        cleaned = self._remove_html_tags(cleaned)
        cleaned = self._remove_urls(cleaned)
        cleaned = self._remove_mentions(cleaned)
        cleaned = self._normalize_hashtags(cleaned)
        cleaned = self._remove_emoji(cleaned)
        cleaned = self._remove_markdown(cleaned)
        cleaned = self._normalize_whitespace(cleaned)

        is_empty = len(cleaned.strip()) == 0

        if is_empty:
            return CleaningResult(
                cleaned_text="",
                word_count=0,
                char_count=0,
                noise_ratio=noise_ratio,
                original_length=original_length,
                is_empty=True,
            )

        words = cleaned.split()
        word_count = len(words)
        char_count = len(cleaned)

        return CleaningResult(
            cleaned_text=cleaned,
            word_count=word_count,
            char_count=char_count,
            noise_ratio=noise_ratio,
            original_length=original_length,
            is_empty=False,
        )

    # ── Kroki pipeline'u ───────────────────────────────────────────────────────

    @staticmethod
    def _decode_html_entities(text: str) -> str:
        """
        Dekoduje encje HTML.
        
        Przykłady: &amp; → &, &lt; → <, &gt; → >, &nbsp; → spacja
        Wykop może kodować znaki specjalne w treści wpisów.
        """
        return html.unescape(text)

    @staticmethod
    def _remove_html_tags(text: str) -> str:
        """
        Usuwa tagi HTML, zachowując tekstową zawartość.
        
        Przykłady:
            <b>tekst</b> → tekst
            <br/> → (newline)  ← zamieniamy <br> na \n
            <p>akapit</p> → akapit\n
        """
        # Zamieniamy <br>, <br/>, <br /> na newline
        text = re.sub(r"<br\s*/?>", "\n", text, flags=re.IGNORECASE)
        # Zamieniamy </p>, </div>, </li> na newline (zachowanie struktury)
        text = re.sub(r"</(p|div|li|tr|h[1-6])>", "\n", text, flags=re.IGNORECASE)
        # Usuwamy wszystkie pozostałe tagi
        text = _RE_HTML_TAGS.sub("", text)
        return text

    @staticmethod
    def _remove_urls(text: str) -> str:
        """
        Usuwa wszystkie URL-e z tekstu.
        
        URL-e nie wnoszą wartości semantycznej do korpusu językowego.
        Usuwamy: http://, https://, ftp://, www.
        """
        return _RE_URL.sub("", text)

    @staticmethod
    def _remove_mentions(text: str) -> str:
        """
        Usuwa wzmianki użytkowników (@username).
        
        Wzmianki nie wnoszą treści — usuwamy je całkowicie,
        nie zachowując nawet nazwy użytkownika.
        """
        return _RE_MENTION.sub("", text)

    @staticmethod
    def _normalize_hashtags(text: str) -> str:
        """
        Normalizuje hashtagi: usuwa # ale zachowuje tekst tagu.
        
        #python → python
        #motoryzacja → motoryzacja
        #ToJestHashtag → ToJestHashtag
        
        Uzasadnienie: tekst tagu ma wartość semantyczną (jest słowem kluczowym),
        ale symbol # to element formatowania, nie treści.
        """
        return _RE_HASHTAG.sub(r"\1", text)

    @staticmethod
    def _remove_emoji(text: str) -> str:
        """
        Usuwa emoji i symbole piktograficzne.
        
        Technika: sprawdzamy kategorię Unicode każdego znaku.
        Kategorie usuwane:
            So = Symbol, other (emoji)
            Sm = Symbol, math
            Sc = Symbol, currency (zostawiamy, bo mają wartość)
        
        Zostawiamy: litery, cyfry, interpunkcję, znaki walut.
        Zachowujemy polskie znaki diakrytyczne (kategoria Ll/Lu).
        """
        # Używamy unicodedata do kategoryzacji znaków
        # Zachowujemy: Litery (L*), Cyfry (N*), Interpunkcję (P*),
        #              Separatory (Z*), Spację, Znaki walutowe (Sc)
        # Usuwamy: So (symbole/emoji), Sm (symbole matematyczne, poza + - = etc.)

        cleaned_chars = []
        for char in text:
            cat = unicodedata.category(char)
            # Zachowaj litery (w tym polskie), cyfry, interpunkcję, separatory
            if cat.startswith(("L", "N", "P", "Z")):
                cleaned_chars.append(char)
            # Zachowaj podstawowe znaki ASCII (spacja, znaki sterujące jak \n)
            elif ord(char) < 128:
                cleaned_chars.append(char)
            # Zachowaj znaki walut (€, $, zł, etc.) — mają wartość semantyczną
            elif cat == "Sc":
                cleaned_chars.append(char)
            # Wszystko inne (emoji, symbole dekoracyjne) — pomiń
            # else: pomiń

        return "".join(cleaned_chars)

    @staticmethod
    def _remove_markdown(text: str) -> str:
        """
        Usuwa formatowanie markdown, zachowując tekst.
        
        Przykłady:
            **bold** → bold
            *italic* → italic
            ~~strike~~ → strike
            `kod` → kod
            ```blok kodu``` → (usunięte — kod nie wnosi wartości językowej)
            [tekst](url) → tekst
            # Nagłówek → Nagłówek
            > cytat → cytat
        """
        # Bloki kodu usuwamy całkowicie (zawierają kod, nie tekst naturalny)
        text = _RE_MD_CODE_BLOCK.sub("", text)

        # Linki markdown: zachowujemy tekst, usuwamy URL
        text = _RE_MD_IMAGE.sub("", text)  # Obrazki: usuwamy całkowicie
        text = _RE_MD_LINK.sub(r"\1", text)  # Linki: zachowujemy tekst

        # Formatowanie: usuwamy znaczniki, zachowujemy treść
        text = _RE_MD_BOLD.sub(lambda m: m.group(1) or m.group(2), text)
        text = _RE_MD_ITALIC.sub(lambda m: m.group(1) or m.group(2), text)
        text = _RE_MD_STRIKE.sub(r"\1", text)
        text = _RE_MD_INLINE_CODE.sub(r"\1", text)

        # Nagłówki: usuwamy symbole #
        text = _RE_MD_HEADER.sub("", text)

        # Cytaty blokowe: usuwamy >
        text = _RE_MD_BLOCKQUOTE.sub("", text)

        # Poziome linie
        text = _RE_MD_HR.sub("", text)

        # Listy: usuwamy znaczniki - * + lub 1. 2.
        text = _RE_MD_LIST.sub("", text)

        return text

    @staticmethod
    def _normalize_whitespace(text: str) -> str:
        """
        Normalizuje białe znaki:
            - Znaki kontrolne → usuwamy
            - Wielokrotne spacje (w linii) → jedna spacja
            - 3+ kolejnych nowych linii → dwie nowe linie (jeden akapit)
            - \r\n, \r → \n
            - Trim końców i początku
        """
        # Usuń znaki kontrolne (oprócz \n, \t)
        text = _RE_CONTROL_CHARS.sub("", text)

        # Normalizuj Windows/Mac line endings
        text = text.replace("\r\n", "\n").replace("\r", "\n")

        # Zamień tabulatory na spację
        text = text.replace("\t", " ")

        # Wielokrotne spacje w obrębie linii → jedna spacja
        text = _RE_MULTI_SPACE.sub(" ", text)

        # Wielokrotne nowe linie → maksymalnie dwie (jeden pusty wiersz)
        text = _RE_MULTI_NEWLINE.sub("\n\n", text)

        # Trim białych znaków z początku i końca każdej linii
        lines = [line.strip() for line in text.split("\n")]
        text = "\n".join(lines)

        # Trim całości
        text = text.strip()

        return text

    @staticmethod
    def _calculate_noise_ratio(text: str) -> float:
        """
        Oblicza stosunek "szumu" (URL/tagi/wzmianki) do całkowitej liczby tokenów.
        
        Szum obliczamy NA SUROWYM TEKŚCIE przed czyszczeniem.
        Używane do odrzucenia wpisów zdominowanych przez metadane.
        
        Returns:
            Float [0.0, 1.0] — 0.0 = brak szumu, 1.0 = sam szum
        """
        tokens = text.split()
        if not tokens:
            return 0.0

        noise_tokens = _RE_NOISE_TOKEN.findall(text)
        return len(noise_tokens) / len(tokens)

    def get_statistics(self, text: str) -> dict:
        """
        Zwraca szczegółowe statystyki tekstu (do debugowania i analizy).
        """
        result = self.clean(text)
        return {
            "original_length": result.original_length,
            "cleaned_length": result.char_count,
            "word_count": result.word_count,
            "noise_ratio": round(result.noise_ratio, 3),
            "compression_ratio": round(
                result.char_count / result.original_length, 3
            ) if result.original_length > 0 else 0.0,
            "is_empty": result.is_empty,
        }
