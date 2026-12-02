"""Domain code of captioning: one BLIP caption per image.

No RabbitMQ or media-downloader here, so the plugin (main.py) and the
validation script (validation/ground_truth.py) run exactly the same logic.
"""
import torch
from lavis.models import load_model_and_preprocess
from PIL import Image

TAGSET = "Caption"  # tag type 1 (alphanumerical)
MAX_IMAGE_SIZE = 1024  # max pixels on longest side


def load_model(device):
    """Return (model, vis_processors) for BLIP base_coco on the given torch device."""
    model, vis_processors, _ = load_model_and_preprocess(
        name="blip_caption", model_type="base_coco", is_eval=True, device=device
    )
    return model, vis_processors


def safe_load_image(media_path):
    """Load and resize image to prevent VRAM overflow."""
    raw_image = Image.open(media_path)
    raw_image.verify()
    raw_image = Image.open(media_path).convert("RGB")

    if max(raw_image.size) > MAX_IMAGE_SIZE:
        raw_image.thumbnail((MAX_IMAGE_SIZE, MAX_IMAGE_SIZE))

    return raw_image


def caption(model, vis_processors, device, media_path) -> str:
    """Return the caption BLIP generates for one image."""
    image_tensor = vis_processors["eval"](safe_load_image(media_path)).unsqueeze(0).to(device)

    with torch.no_grad():
        result = model.generate({"image": image_tensor}, max_length=40, num_beams=3)[0]

    if torch.cuda.is_available():
        torch.cuda.empty_cache()

    return result
