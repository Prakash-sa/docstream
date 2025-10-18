from __future__ import annotations
from typing import Dict, Any, List, Tuple
from PIL import Image, ImageDraw
import pytesseract

def ocr_image(image: Image.Image) -> Dict[str, Any]:
    # Use the tesseract TSV output to get word boxes
    data = pytesseract.image_to_data(image, output_type=pytesseract.Output.DICT)
    text = pytesseract.image_to_string(image)
    return {"text": text, "data": data}

def redact_on_image(image: Image.Image, boxes: List[Tuple[int,int,int,int]]) -> Image.Image:
    draw = ImageDraw.Draw(image)
    for (x, y, w, h) in boxes:
        draw.rectangle([x, y, x+w, y+h], fill="black")
    return image
