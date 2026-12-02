"""Domain code of face recognition: find the faces in an image and name them.

No RabbitMQ or media-downloader here, so the plugin (main.py) and the
validation script (validation/ground_truth.py) run exactly the same logic.

Naming is stateful: a face that matches no known face becomes a new known face
called "Unknown<n>". The names therefore depend on the order images arrive in
and on the faces already known; the number of faces per image does not.
"""
import glob
import logging
import os

import face_recognition

logger = logging.getLogger(__name__)

COUNT_TAGSET = "Number of faces"  # tag type 5 (numerical)
NAMES_TAGSET = "faces"            # tag type 1 (alphanumerical)


class KnownFaces:
    """The faces seen so far, as {name: face encoding}."""

    def __init__(self, tolerance: float = 0.6):
        self.tolerance = tolerance
        self.encodings: dict[str, object] = {}

    def load_dir(self, directory: str):
        """Load one known face per image file in directory, named after the file."""
        files = []
        for ext in ["*.jpg", "*.png", "*.jpeg", "*.JPG", "*.PNG", "*.JPEG"]:
            files.extend(glob.glob(os.path.join(directory, ext)))
        logger.info("Found %d known face files in %s", len(files), directory)
        for path in files:
            try:
                encoding = face_recognition.face_encodings(face_recognition.load_image_file(path))
                if encoding:
                    name = os.path.splitext(os.path.basename(path))[0]
                    self.encodings[name] = encoding[0]
                    logger.info("Loaded known face: %s", name)
            except Exception as e:
                logger.warning("Failed to load face from %s: %s", path, e)

    def rename(self, old_name: str, new_name: str) -> bool:
        if old_name not in self.encodings:
            return False
        self.encodings[new_name] = self.encodings.pop(old_name)
        return True

    def recognize(self, media_path: str) -> list[tuple[str, tuple, bool]]:
        """Return one (name, location, is_new) per face found in the image.

        location is (top, right, bottom, left) in pixels. is_new is True when
        the face matched no known face and was added under a new name.
        """
        image = face_recognition.load_image_file(media_path)
        faces = []
        for location in face_recognition.face_locations(image):
            encoding = face_recognition.face_encodings(image, [location])[0]
            name = self._match(encoding)
            if name is None:
                name = "Unknown" + str(len(self.encodings) + 1)
                self.encodings[name] = encoding
                faces.append((name, location, True))
            else:
                faces.append((name, location, False))
        return faces

    def _match(self, encoding):
        # With at most one known face, every face counts as new (as the plugin always did)
        if len(self.encodings) <= 1:
            return None
        names = list(self.encodings.keys())
        matches = face_recognition.compare_faces(
            list(self.encodings.values()), encoding, tolerance=self.tolerance
        )
        for name, matched in zip(names, matches):
            if matched:
                return name
        return None
