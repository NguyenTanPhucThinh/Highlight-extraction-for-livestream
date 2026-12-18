"""Deterministic, dataset-free text features for pilot diagnostics."""
import re
import unicodedata


def _tokens(text: str) -> list[str]:
    # Canonically equivalent Vietnamese text shares tokens; accents are retained.
    normalized = unicodedata.normalize('NFC', text.casefold())
    return re.findall(r'[^\W_]+', normalized, flags=re.UNICODE)


def features(text: str, before: str = '', after: str = '') -> dict[str, int | float]:
    """Return word count, trigram repetition, and maximum adjacent similarity.

    Inputs are strings, with absent neighbors represented by empty strings.
    NFC normalization and casefolding precede tokenization into Unicode
    alphanumeric runs (underscores and punctuation separate words).
    Accents are preserved; digits count as words. Non-string inputs raise
    TypeError rather than being silently converted.

    Repetition is (trigram occurrences - distinct trigrams) / occurrences,
    including overlapping windows, or zero for fewer than three words.
    Jaccard uses token sets, ignoring frequency, and is zero for an empty
    union (including two empty inputs). No text or dataset is read externally.
    """
    if not all(isinstance(value, str) for value in (text, before, after)):
        raise TypeError('text, before, and after must be strings')
    words = _tokens(text)
    trigrams = list(zip(words, words[1:], words[2:]))
    current = set(words)
    similarities = []
    for neighbor in (before, after):
        adjacent = set(_tokens(neighbor))
        union = current | adjacent
        similarities.append(len(current & adjacent) / len(union) if union else 0.0)
    return {
        'tokens': len(words),
        'repeat_trigram': (len(trigrams) - len(set(trigrams))) / len(trigrams)
        if trigrams else 0.0,
        'neighbor_jaccard': max(similarities),
    }
