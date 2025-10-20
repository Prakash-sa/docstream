from __future__ import annotations
from typing import Dict, Any, List, Tuple
from .pii import find_pii_spans

def _collect_word_boxes(tsv: Dict[str, list]) -> List[Dict[str, int]]:
    # Build a list of words with bbox and char offsets by concatenating words with spaces
    words = []
    n = len(tsv["text"])
    cursor = 0
    for i in range(n):
        txt = tsv["text"][i]
        if not txt or txt.strip() == "":
            continue
        w = {
            "text": txt,
            "left": int(tsv["left"][i]),
            "top": int(tsv["top"][i]),
            "width": int(tsv["width"][i]),
            "height": int(tsv["height"][i]),
            "start": cursor,
            "end": cursor + len(txt),
        }
        words.append(w)
        cursor += len(txt) + 1  # space
    return words

def map_spans_to_boxes(text: str, tsv: Dict[str, list]) -> List[Tuple[int,int,int,int]]:
    """Approximate: map text spans to union of boxes whose char range overlaps the span."""
    words = _collect_word_boxes(tsv)
    boxes: List[Tuple[int,int,int,int]] = []
    spans = list(find_pii_spans(text))
    for _, s, e in spans:
        # find overlapping words
        candidates = [w for w in words if not (w["end"] <= s or w["start"] >= e)]
        if not candidates:
            continue
        # union bbox
        left = min(c["left"] for c in candidates)
        top = min(c["top"] for c in candidates)
        right = max(c["left"] + c["width"] for c in candidates)
        bottom = max(c["top"] + c["height"] for c in candidates)
        boxes.append((left, top, right - left, bottom - top))
    return boxes
