"""Run one plugin's domain code on a list of images and print the results.

This file runs *inside* the plugin's own Docker image (started by
ground_truth.py), so it has exactly the libraries and model versions the plugin
has. It imports the plugin's domain.py and nothing that talks to RabbitMQ, the
media downloader or the server.

    python run_plugin.py <exif|classifier|faces|captioning> IMAGE...

Prints one line per image:
    GT {"path": ..., "taggings": [[tagset, value], ...]}
    GT {"path": ..., "error": "..."}            when the plugin fails on that image
The "GT " prefix separates results from anything the libraries print themselves.
"""
import json
import sys

# go-server/plugins is mounted at /plugins, so this always runs the
# domain code currently in the repository, not what was copied into the image.
PLUGIN_DIRS = {
    "exif": "/plugins/standalone_exif_extractor",
    "classifier": "/plugins/standalone_classifier",
    "faces": "/plugins/standalone_face_recognition",
    "captioning": "/plugins/standalone_captioning",
}


# Each setup function loads what the plugin needs once (models, known faces) and
# returns a function that turns one image into (taggings, extra fields).

def setup_exif():
    import domain

    def process(path):
        return list(domain.read_exif(path).items()), {}
    return process


def setup_classifier():
    import domain
    model = domain.load_model()

    def process(path):
        labels = domain.detect_labels(model, path)
        return [(domain.TAGSET, label) for label in labels], {"shows_people": domain.shows_people(labels)}
    return process


def setup_faces():
    # Starts with no known faces, like a pipeline with an empty known_faces volume.
    # Images are handled in the order given, which decides the "Unknown<n>" names.
    import domain
    known_faces = domain.KnownFaces()

    def process(path):
        names = [name for name, _location, _is_new in known_faces.recognize(path)]
        return [(domain.COUNT_TAGSET, str(len(names)))] + [(domain.NAMES_TAGSET, n) for n in names], {}
    return process


def setup_captioning():
    import torch
    import domain
    device = torch.device("cuda" if torch.cuda.is_available() else "cpu")
    model, vis_processors = domain.load_model(device)

    def process(path):
        return [(domain.TAGSET, domain.caption(model, vis_processors, device, path))], {}
    return process


SETUP = {"exif": setup_exif, "classifier": setup_classifier, "faces": setup_faces, "captioning": setup_captioning}


def main():
    plugin, images = sys.argv[1], sys.argv[2:]
    sys.path.insert(0, PLUGIN_DIRS[plugin])  # makes `import domain` find this plugin's domain.py
    process = SETUP[plugin]()
    for path in images:
        try:
            taggings, extra = process(path)
            result = {"path": path, "taggings": taggings, **extra}
        except Exception as e:
            result = {"path": path, "error": f"{type(e).__name__}: {e}"}
        print("GT " + json.dumps(result), flush=True)


if __name__ == "__main__":
    main()
