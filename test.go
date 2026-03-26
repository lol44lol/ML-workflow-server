package main

import (
	"context"
	"fmt"
	"log"
	"time"

	pb "dataset-creator/proto/file"

	"google.golang.org/grpc"
)

func main() {

	// 1. Connect to Python gRPC server
	conn, err := grpc.Dial("localhost:50051", grpc.WithInsecure())
	if err != nil {
		log.Fatal("connection failed:", err)
	}
	defer conn.Close()

	client := pb.NewFileServiceClient(conn)

	// 2. Create request
	req := &pb.FileRequest{
		FileName: "student_dropout_dataset_v3.csv",
		FilePath: "C:\\Users\\lol44\\GolandProjects\\dataset-creator\\tabular\\student_dropout_dataset_v3.csv",
	}

	// 3. Call Python service
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	res, err := client.SendFileInfo(ctx, req)
	if err != nil {
		log.Fatal("RPC failed:", err)
	}

	// 4. Print response
	fmt.Println("Status:", res.Status)
	fmt.Println("File Size:", res.FileSize)
}
