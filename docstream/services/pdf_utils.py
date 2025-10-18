from __future__ import annotations
from typing import List
from pdf2image import convert_from_path
from PIL import Image

def pdf_to_images(pdf_path: str, dpi: int = 300) -> List[Image.Image]:
    # convert_from_path requires poppler installed
    return convert_from_path(pdf_path, dpi=dpi)

def images_to_pdf(images: list[Image.Image], out_path: str) -> str:
    if not images:
        raise ValueError("No images to write")
    images[0].save(out_path, save_all=True, append_images=images[1:])
    return out_path
