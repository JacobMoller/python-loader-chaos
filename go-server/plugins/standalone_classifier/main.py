import json
import logging
import time

import torch

import media_downloader_client
import rabbitMQ_standalone

import domain

# =========================
# LOGGING
# =========================
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(threadName)s - %(message)s",
)
logger = logging.getLogger(__name__)

# =========================
# CONFIG
# =========================
PLUGIN_NAME = "classifier"

if torch.cuda.is_available():
    logger.info("GPU detected: %s (CUDA %s)", torch.cuda.get_device_name(0), torch.version.cuda)
else:
    logger.info("No CUDA GPU available – falling back to CPU.")

RABBITMQ_PUBLISH_KEY = f"tagging.not_added.1.{domain.TAGSET}"

# Images with people are passed on to the face recognition plugin
PEOPLE_DETECTED_KEY = "people_detected"

model = None


# =========================
# HANDLER
# =========================
def handle_media(body: bytes, routing_key: str):
    # media.* messages are published by the server as {"ID", "MediaURI", "ThumbnailURI"}
    data = json.loads(body)
    media_id = data.get("ID")
    media_uri = data.get("MediaURI")
    if not media_id or not media_uri:
        logger.warning("Malformed message, skipping: %s", data)
        return

    t0 = time.time()
    logger.info("Processing ID=%s URI=%s", media_id, media_uri)

    with media_downloader_client.local_media(media_uri) as media_path:
        labels = domain.detect_labels(model, media_path)

    for label in labels:
        rabbitMQ_standalone.publish(
            RABBITMQ_PUBLISH_KEY,
            json.dumps({"taggingValue": label, "mediaID": media_id}),
        )

    logger.info("ID=%s: labels=%s in %ss", media_id, labels, round(time.time() - t0, 2))

    # ── Produce work for the face recognition plugin ─────────────────────
    if domain.shows_people(labels):
        rabbitMQ_standalone.publish(
            PEOPLE_DETECTED_KEY,
            json.dumps({"ID": media_id, "MediaURI": media_uri}),
        )
        logger.info("Human detected in ID=%s (labels=%s), published %s",
                    media_id, set(labels) & domain.HUMAN_LABELS, PEOPLE_DETECTED_KEY)


# =========================
# MAIN
# =========================
def main():
    global model
    logger.info("Starting standalone YOLO-World Plugin...")

    model = domain.load_model()
    logger.info("Model loaded.")

    rabbitMQ_standalone.consume(PLUGIN_NAME, ["media.*"], handle_media)


if __name__ == "__main__":
    main()
