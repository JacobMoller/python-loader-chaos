"""Domain code of the classifier: which labels YOLO-World finds in an image.

No RabbitMQ or media-downloader here, so the plugin (main.py) and the
validation script (validation/ground_truth.py) run exactly the same logic.
"""
import json
import logging
import os

import torch
from ultralytics import YOLO

logger = logging.getLogger(__name__)

MODEL_PATH = "yolov8s-world.pt"
CONF_THRESHOLD = 0.40
LABELS_FILE = os.path.join(os.path.dirname(__file__), "text_labels.json")

TAGSET = "Image Classification"  # tag type 1 (alphanumerical)

# Labels that mean the image shows people; those images go on to face recognition
HUMAN_LABELS = {"person", "man", "woman", "child", "face", "hand"}

DEVICE = 0 if torch.cuda.is_available() else "cpu"


def load_text_labels(path: str = LABELS_FILE) -> list[str]:
    with open(path, "r", encoding="utf-8") as f:
        labels = json.load(f)
    if not isinstance(labels, list) or not all(isinstance(l, str) for l in labels):
        raise ValueError("text_labels.json must contain a JSON array of strings.")
    logger.info("Loaded %d labels from %s", len(labels), path)
    return labels


def load_model() -> YOLO:
    """Load YOLO-World with the open-vocabulary labels from text_labels.json."""
    model = YOLO(MODEL_PATH)
    model.set_classes(load_text_labels())
    return model


def detect_labels(model: YOLO, media_path: str) -> list[str]:
    """Return the distinct labels detected in one image, in detection order."""
    results = model(
        media_path,
        show=False,
        save=False,
        stream=False,
        device=DEVICE,
        conf=CONF_THRESHOLD,
        verbose=False,
    )
    labels = []
    for result in results:
        for box in result.boxes:
            name = result.names[int(box.cls[0])]
            if name not in labels:
                labels.append(name)
    return labels


def shows_people(labels: list[str]) -> bool:
    """True when face recognition should run on the image."""
    return bool(set(labels) & HUMAN_LABELS)
