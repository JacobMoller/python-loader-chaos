import json
import os
import logging

import media_downloader_client
import rabbitMQ_standalone

import domain

from PIL import Image

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(threadName)s - %(message)s",
)
logger = logging.getLogger(__name__)

PLUGIN_NAME = "face_recognition"

# Published by the classifier when it detects people: {"ID", "MediaURI"}
PEOPLE_DETECTED_KEY = "people_detected"
# Published by the server when a tag of the faces tagset is renamed: {"OldName", "NewName"}
TAG_UPDATE_KEY = "tag_update.faces"

KNOWN_FACE_DIR = os.environ.get("KNOWN_FACE_DIR", "/app/known_faces")
FACE_TOLERANCE = float(os.environ.get("FACE_TOLERANCE", "0.6"))

# Both message types are handled on the same worker thread (see
# rabbitMQ_standalone.consume), so no lock is needed around the known faces
known_faces = domain.KnownFaces(tolerance=FACE_TOLERANCE)


# =========================
# FACE CROPS
# =========================
def save_face_crop(image_path: str, face_location: tuple, face_name: str):
    try:
        img = Image.open(image_path)
        top, right, bottom, left = face_location
        width, height = img.size
        margin_x = int((right - left) * 0.2)
        margin_y = int((bottom - top) * 0.2)
        img_cropped = img.crop((
            max(left - margin_x, 0),
            max(top - margin_y, 0),
            min(right + margin_x, width),
            min(bottom + margin_y, height),
        ))
        img_cropped.save(os.path.join(KNOWN_FACE_DIR, face_name + ".jpg"))
        logger.info("Saved face crop: %s", face_name)
    except Exception as e:
        logger.warning("Failed to save face crop for %s: %s", face_name, e)


# =========================
# HANDLERS
# =========================
def handle_message(body: bytes, routing_key: str):
    if routing_key == TAG_UPDATE_KEY:
        handle_tag_update(json.loads(body))
    else:
        handle_people_detected(json.loads(body))


def handle_tag_update(data):
    old_name = data["OldName"]
    new_name = data["NewName"]

    logger.info("Tag update: %s -> %s", old_name, new_name)

    if known_faces.rename(old_name, new_name):
        old_path = os.path.join(KNOWN_FACE_DIR, old_name + ".jpg")
        new_path = os.path.join(KNOWN_FACE_DIR, new_name + ".jpg")
        if os.path.exists(old_path):
            os.rename(old_path, new_path)
        logger.info("Renamed face: %s -> %s", old_name, new_name)
    else:
        logger.warning("Face %s not found in known faces", old_name)


def handle_people_detected(data):
    media_id = data["ID"]
    media_uri = data["MediaURI"]

    logger.info("Processing media ID=%s URI=%s", media_id, media_uri)

    with media_downloader_client.local_media(media_uri) as media_path:
        recognize_faces(media_id, media_path)

    logger.info("Done with media ID=%s", media_id)


def recognize_faces(media_id, media_path):
    faces = known_faces.recognize(media_path)

    # Publish face count
    rabbitMQ_standalone.publish(
        f"tagging.not_added.5.{domain.COUNT_TAGSET}",
        json.dumps({"taggingValue": str(len(faces)), "mediaID": media_id}),
    )
    logger.info("Found %d face(s) in media ID=%s", len(faces), media_id)

    for name, location, is_new in faces:
        _publish_face_tag(name, media_id)
        if is_new:
            save_face_crop(media_path, location, name)
            logger.info("New face: %s in ID=%s", name, media_id)
        else:
            logger.info("Matched face: %s in ID=%s", name, media_id)


def _publish_face_tag(face_name: str, media_id):
    rabbitMQ_standalone.publish(
        f"tagging.not_added.1.{domain.NAMES_TAGSET}",
        json.dumps({"taggingValue": face_name, "mediaID": media_id}),
    )


# =========================
# MAIN
# =========================
def main():
    logger.info("Starting standalone Face Recognition Plugin...")

    os.makedirs(KNOWN_FACE_DIR, exist_ok=True)
    known_faces.load_dir(KNOWN_FACE_DIR)

    rabbitMQ_standalone.consume(PLUGIN_NAME, [PEOPLE_DETECTED_KEY, TAG_UPDATE_KEY], handle_message)


if __name__ == "__main__":
    main()
