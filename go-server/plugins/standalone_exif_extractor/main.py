import json
import logging
import os

import grpc
import dataloader_pb2
import dataloader_pb2_grpc
import media_downloader_client
import rabbitMQ_standalone

import domain

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
)
logger = logging.getLogger(__name__)

PLUGIN_NAME = "exif_extractor"

GRPC_HOST = os.getenv("GRPC_HOST", "go-server")
GRPC_PORT = os.getenv("GRPC_PORT", "50051")

grpc_stub = None


def get_tag_type_id(stub, tagset_name):
    """
    Query the gRPC server to get the tagTypeId for a given tagset name.
    Returns the tagTypeId if found, None otherwise.
    """
    try:
        response = stub.getTagSetByName(
            dataloader_pb2.GetTagSetRequestByName(name=tagset_name)
        )
        return response.tagTypeId
    except grpc.RpcError as e:
        if e.code() == grpc.StatusCode.NOT_FOUND:
            logger.warning("Tagset '%s' not found in database, skipping.", tagset_name)
        else:
            logger.error("gRPC error while fetching tagset '%s': %s", tagset_name, e)
        return None


def process_exif(media_id, media_path):
    for tagset, value in domain.read_exif(media_path).items():
        tag_type_id = get_tag_type_id(grpc_stub, tagset)
        if tag_type_id is None:
            logger.warning("Skipping %s for ID=%s: tagset '%s' not found", tagset, media_id, tagset)
            continue
        rabbitMQ_standalone.publish(
            f"tagging.not_added.{tag_type_id}.{tagset}",
            json.dumps({"taggingValue": value, "mediaID": media_id}),
        )
        logger.info("Published %s: %s for ID=%s", tagset, value, media_id)


def handle_media(body: bytes, routing_key: str):
    # media.* messages are published by the server as {"ID", "MediaURI", "ThumbnailURI"}
    data = json.loads(body)
    media_id = data.get("ID")
    media_uri = data.get("MediaURI")
    if not media_id or not media_uri:
        logger.warning("Malformed media message: %s", data)
        return

    logger.info("Processing media ID=%s URI=%s", media_id, media_uri)

    with media_downloader_client.local_media(media_uri) as media_path:
        process_exif(media_id, media_path)

    logger.info("Done with media ID=%s", media_id)


def main():
    global grpc_stub
    logger.info("Starting standalone EXIF Extractor Plugin...")

    # Connect to gRPC server (dataloader)
    grpc_stub = dataloader_pb2_grpc.DataLoaderStub(grpc.insecure_channel(f"{GRPC_HOST}:{GRPC_PORT}"))
    logger.info("Connected to gRPC server at %s:%s", GRPC_HOST, GRPC_PORT)

    rabbitMQ_standalone.consume(PLUGIN_NAME, ["media.*"], handle_media)


if __name__ == "__main__":
    main()
