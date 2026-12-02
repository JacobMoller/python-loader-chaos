"""Domain code of the EXIF extractor: which taggings an image's EXIF data gives.

No RabbitMQ, gRPC or media-downloader here, so the plugin (main.py) and the
validation script (validation/ground_truth.py) run exactly the same logic.
"""
import logging
from datetime import datetime

from exif import Image

logger = logging.getLogger(__name__)

# Tagsets this plugin writes to, with the tag type each is created with when
# the tagsets are imported (LscTagsetFile.csv / `cli.py add tagset Location 1`).
TIMESTAMP_TAGSET = "Timestamp UTC"   # tag type 2 (timestamp)
LOCATION_TAGSET = "Location"         # tag type 1 (alphanumerical)


def read_exif(media_path: str) -> dict[str, str]:
    """Return the EXIF taggings of one image as {tagset name: tagging value}.

    - "Timestamp UTC": the EXIF datetime as "YYYY-MM-DD HH:MM:SS"
    - "Location":      "<latitude> <longitude>" in decimal degrees

    A tagset is left out when the image has no (readable) value for it.
    """
    try:
        with open(media_path, "rb") as f:
            image = Image(f.read())
    except Exception as e:
        logger.error("Error reading image %s: %s", media_path, e)
        return {}

    if not image.has_exif:
        return {}

    taggings = {}
    all_tags = image.list_all()

    if "datetime" in all_tags:
        try:
            taggings[TIMESTAMP_TAGSET] = datetime.strptime(
                image.datetime, "%Y:%m:%d %H:%M:%S"
            ).strftime("%Y-%m-%d %H:%M:%S")
        except Exception as e:
            logger.warning("Failed to parse EXIF datetime for %s: %s", media_path, e)

    if all(t in all_tags for t in ["gps_latitude", "gps_longitude", "gps_latitude_ref", "gps_longitude_ref"]):
        try:
            lat = _dms_to_float(image.gps_latitude, image.gps_latitude_ref)
            lon = _dms_to_float(image.gps_longitude, image.gps_longitude_ref)
            taggings[LOCATION_TAGSET] = f"{lat} {lon}"
        except Exception as e:
            logger.warning("Failed to parse GPS for %s: %s", media_path, e)

    return taggings


def _dms_to_float(dms, ref) -> float:
    deg, min_, sec = dms
    value = deg + min_ / 60 + sec / 3600
    return -value if ref in ["S", "W"] else value
