package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"os"
	"time"

	md "media_downloader/gen/go"

	amqp "github.com/rabbitmq/amqp091-go"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	pb "m3.dataloader/dataloader"
	rmq "m3.dataloader/rabbitMQ"
)

const (
	maxGrpcRetries  = 3
	grpcRetryDelay  = 2 * time.Second
	downloadTimeout = 30 * time.Second
)

var prod *rmq.Producer
var downloader md.MediaDownloaderClient
var defaultTagTypeId int64 = 1

// Tag type of tagSet... looked up once at startup
var tagTypeId int64

func main() {
	// Validation mode: `standalone_color_detector classify FILE...` runs only the
	// domain code (extractColor) and prints one JSON line per file, without
	// RabbitMQ or gRPC. Used by validation/ground_truth.py.
	if len(os.Args) > 1 && os.Args[1] == "classify" {
		classifyFiles(os.Args[2:])
		return
	}

	prod = rmq.ProducerConnexionInit()
	defer prod.ConnexionEnd()
	log.Println("producer created")

	// setup gRPC client to media-downloader as we need to analyze the image
	target := os.Getenv("MEDIA_DOWNLOADER_TARGET")
	if target == "" {
		target = "media-downloader:50052"
	}
	conn, err := grpc.NewClient(target, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		log.Fatalf("Failed to create media-downloader client for %s: %v", target, err)
	}
	defer conn.Close()

	downloader = md.NewMediaDownloaderClient(conn)
	log.Printf("media-downloader client created -> %s", target)

	// setup gRPC client to the dataloader (go-server) to look up the tag type of our tagset
	// (this was added to mimic the behavior of the exif_extractor plugin, which also needs to know the tag type of its tagset)
	grpcHost := os.Getenv("GRPC_HOST")
	if grpcHost == "" {
		grpcHost = "go-server"
	}
	grpcPort := os.Getenv("GRPC_PORT")
	if grpcPort == "" {
		grpcPort = "50051"
	}
	dataloaderTarget := fmt.Sprintf("%s:%s", grpcHost, grpcPort)
	dataloaderConn, err := grpc.NewClient(dataloaderTarget, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		log.Fatalf("Failed to create dataloader client for %s: %v", dataloaderTarget, err)
	}
	tagTypeId, err = getTagTypeId(pb.NewDataLoaderClient(dataloaderConn), tagSet)

	// The dataloader is only needed for this lookup
	dataloaderConn.Close()
	if err != nil {
		log.Fatalf("Failed to get tag type: %v", err)
	}

	rmq.Consume("color_detector", []string{"media.*"}, processMessage)
}

func processMessage(d amqp.Delivery) {
	log.Println("new message")
	var message map[string]string
	err := json.Unmarshal(d.Body, &message)
	if err != nil {
		log.Printf("Failed to parse message body: %v", err)
		return
	}

	// media.* messages are published by the server as {"ID", "MediaURI", "ThumbnailURI"}
	mediaId, ok := message["ID"]
	if !ok {
		log.Printf("Missing ID in message body")
		return
	}

	mediaURI, ok := message["MediaURI"]
	if !ok {
		log.Printf("Missing MediaURI in message body")
		return
	}

	mediaPath, err := requestMedia(mediaURI)
	if err != nil {
		log.Printf("Skipping media %s: %v", mediaId, err)
		return
	}
	defer releaseMedia(mediaURI)

	color, err := extractColor(mediaPath)
	if err != nil {
		log.Printf("Failed to extract color for media %s: %v", mediaId, err)
		return
	}

	body := fmt.Sprintf(`{"taggingValue": "%s", "mediaID": "%s"}`, color, mediaId)

	// Publish the result
	rmq.PublishMessage(prod, body, fmt.Sprintf("tagging.not_added.%d.%s", tagTypeId, tagSet))
}

func getTagTypeId(dataloader pb.DataLoaderClient, tagsetName string) (int64, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	tagset, err := dataloader.GetTagSetByName(ctx, &pb.GetTagSetRequestByName{Name: tagsetName})
	if err != nil {
		if status.Code(err) == codes.NotFound {
			log.Printf("Tagset %q not found, using default tag type %d", tagsetName, defaultTagTypeId)
			return defaultTagTypeId, nil
		}
		return 0, fmt.Errorf("could not look up tagset %q: %w", tagsetName, err)
	}

	log.Printf("Tagset %q has tag type %d", tagsetName, tagset.GetTagTypeId())
	return tagset.GetTagTypeId(), nil
}

func requestMedia(mediaURI string) (string, error) {
	var lastErr error
	for attempt := 1; attempt <= maxGrpcRetries; attempt++ {
		ctx, cancel := context.WithTimeout(context.Background(), downloadTimeout)
		resp, err := downloader.RequestMedia(ctx, &md.RequestMediaRequest{MediaUri: mediaURI})
		cancel()
		if err == nil {
			return resp.GetMediaPath(), nil
		}
		if status.Code(err) == codes.NotFound {
			return "", fmt.Errorf("media not found: %s", mediaURI)
		}
		lastErr = err
		log.Printf("RequestMedia failed (attempt %d/%d) for %s: %v", attempt, maxGrpcRetries, mediaURI, err)
		if attempt < maxGrpcRetries {
			time.Sleep(grpcRetryDelay * time.Duration(attempt))
		}
	}
	return "", fmt.Errorf("could not download %s: %w", mediaURI, lastErr)
}

func releaseMedia(mediaURI string) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if _, err := downloader.ReleaseMedia(ctx, &md.ReleaseMediaRequest{MediaUri: mediaURI}); err != nil {
		log.Printf("ReleaseMedia failed for %s: %v", mediaURI, err)
	}
}

func classifyFiles(paths []string) {
	out := json.NewEncoder(os.Stdout)
	for _, path := range paths {
		color, err := extractColor(path)
		result := map[string]string{"path": path, "tagset": tagSet, "value": color}
		if err != nil {
			result = map[string]string{"path": path, "error": err.Error()}
		}
		if err := out.Encode(result); err != nil {
			log.Fatalf("Failed to write result: %v", err)
		}
	}
}
