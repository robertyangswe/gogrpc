/*
gRPC Bookstore Client
=====================
Shows how to call each of the four RPC types against the BookStore server.

Run the server first:  go run ./server
Then run this file:    go run ./client

Go differences from Python:
  - grpc.Dial() / grpc.NewClient() creates the channel (connection).
  - pb.NewBookStoreClient(conn) creates the stub.
  - Streaming receive: call stream.Recv() in a loop until err == io.EOF.
  - Streaming send (client-streaming): call stream.Send() then stream.CloseAndRecv().
  - Bidi: use a goroutine for receiving while the main goroutine sends.
  - Errors are typed: use status.FromError() to extract code + message.
*/

package main

import (
	"context"
	"fmt"
	"io"
	"log"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"

	pb "gogrpc/generated/bookstore"
)

const serverAddr = "localhost:50051"

// ─────────────────────────────────────────────────────────────────────────────
// 1. Unary RPC
// ─────────────────────────────────────────────────────────────────────────────

// demoUnary shows the simplest pattern: one request → one response.
//
// Python equivalent:
//
//	response = stub.GetBook(GetBookRequest(id="1"))
//
// Go equivalent:
//
//	book, err := client.GetBook(ctx, &pb.GetBookRequest{Id: "1"})
//
// Key Go concepts:
//   - Every gRPC call requires a context.Context for deadlines / cancellation.
//   - Errors are returned as the second value, not raised as exceptions.
//   - status.FromError() unwraps a gRPC error to inspect code + message.
func demoUnary(client pb.BookStoreClient) {
	fmt.Println("\n── 1. Unary: GetBook ─────────────────────────────────────────")

	ctx := context.Background() // no deadline; fine for a demo

	// Success case
	book, err := client.GetBook(ctx, &pb.GetBookRequest{Id: "1"})
	if err != nil {
		log.Fatalf("GetBook failed: %v", err)
	}
	fmt.Printf("  Got: [%s] %q by %s ($%.2f)\n", book.Id, book.Title, book.Author, book.Price)

	// Error case – server returns NOT_FOUND
	_, err = client.GetBook(ctx, &pb.GetBookRequest{Id: "999"})
	if err != nil {
		// status.FromError converts a gRPC error into a *status.Status.
		// This is the Go equivalent of catching grpc.RpcError and calling
		// exc.code() / exc.details() in Python.
		st, _ := status.FromError(err)
		fmt.Printf("  Expected error – code=%s, details=%q\n", st.Code(), st.Message())
	}
}

// ─────────────────────────────────────────────────────────────────────────────
// 2. Server-streaming RPC
// ─────────────────────────────────────────────────────────────────────────────

// demoServerStreaming: one request, then receive many responses in a loop.
//
// Python equivalent:
//
//	stream = stub.ListBooks(ListBooksRequest(author_filter=""))
//	for book in stream:          # Python iterates automatically
//	    print(book.title)
//
// Go equivalent: manually call stream.Recv() until err == io.EOF.
// io.EOF is not an error – it means the server closed the stream cleanly.
func demoServerStreaming(client pb.BookStoreClient) {
	fmt.Println("\n── 2. Server-streaming: ListBooks ────────────────────────────")

	ctx := context.Background()

	// The call returns a stream object immediately (before any messages arrive).
	// The actual data comes through stream.Recv() calls below.
	stream, err := client.ListBooks(ctx, &pb.ListBooksRequest{AuthorFilter: ""})
	if err != nil {
		log.Fatalf("ListBooks failed: %v", err)
	}

	// Receive loop: keep calling Recv() until the server signals end-of-stream.
	for {
		book, err := stream.Recv()
		if err == io.EOF {
			break // server finished sending – this is the normal exit
		}
		if err != nil {
			log.Fatalf("ListBooks stream error: %v", err)
		}
		fmt.Printf("  [%s] %q – %s\n", book.Id, book.Title, book.Author)
	}

	fmt.Println("\n  -- Filtered by author 'Martin' --")
	stream, err = client.ListBooks(ctx, &pb.ListBooksRequest{AuthorFilter: "Martin"})
	if err != nil {
		log.Fatalf("ListBooks (filtered) failed: %v", err)
	}
	for {
		book, err := stream.Recv()
		if err == io.EOF {
			break
		}
		if err != nil {
			log.Fatalf("stream error: %v", err)
		}
		fmt.Printf("  [%s] %q\n", book.Id, book.Title)
	}
}

// ─────────────────────────────────────────────────────────────────────────────
// 3. Client-streaming RPC
// ─────────────────────────────────────────────────────────────────────────────

// demoClientStreaming: send many requests, then receive one summary response.
//
// Python equivalent:
//
//	response = stub.AddBooks(new_book_stream(new_books))   # pass a generator
//
// Go equivalent: open the stream, call Send() for each message,
// then call CloseAndRecv() which signals end-of-stream and returns the response.
func demoClientStreaming(client pb.BookStoreClient) {
	fmt.Println("\n── 3. Client-streaming: AddBooks ─────────────────────────────")

	ctx := context.Background()

	// Opening the stream does NOT send any data yet.
	stream, err := client.AddBooks(ctx)
	if err != nil {
		log.Fatalf("AddBooks failed: %v", err)
	}

	newBooks := []*pb.Book{
		{Id: "10", Title: "Refactoring", Author: "Martin Fowler", Price: 44.99, Year: 2018},
		{Id: "11", Title: "Domain-Driven Design", Author: "Eric Evans", Price: 54.99, Year: 2003},
		{Id: "1", Title: "Duplicate", Author: "Nobody", Price: 0.0, Year: 2000}, // duplicate
	}

	// Send each book as a separate message over the stream.
	// The server's AddBooks goroutine receives these via stream.Recv().
	for _, b := range newBooks {
		if err := stream.Send(&pb.AddBookRequest{Book: b}); err != nil {
			log.Fatalf("Send failed: %v", err)
		}
	}

	// CloseAndRecv() signals end-of-stream (like a Python generator returning)
	// and waits for the server's single AddBookResponse.
	resp, err := stream.CloseAndRecv()
	if err != nil {
		log.Fatalf("CloseAndRecv failed: %v", err)
	}
	fmt.Printf("  Success=%v  Message=%q\n", resp.Success, resp.Message)
}

// ─────────────────────────────────────────────────────────────────────────────
// 4. Bidirectional-streaming RPC
// ─────────────────────────────────────────────────────────────────────────────

// demoBidiStreaming: send and receive concurrently.
//
// Python equivalent:
//
//	for summary in stub.RateBooks(rating_stream(ratings)):
//	    print(summary.average)
//
// (Python hides the concurrency; the framework interleaves under the hood.)
//
// In Go, we make the concurrency explicit with a goroutine:
//   - A goroutine loops on stream.Recv() to print summaries as they arrive.
//   - The main goroutine loops on stream.Send() to send ratings.
//   - stream.CloseSend() signals we're done sending; the recv goroutine exits on io.EOF.
//   - A channel (done) lets us wait for the receive goroutine before returning.
//
// This is a key Go pattern: goroutines + channels for concurrent I/O.
func demoBidiStreaming(client pb.BookStoreClient) {
	fmt.Println("\n── 4. Bidirectional-streaming: RateBooks ─────────────────────")

	ctx := context.Background()

	stream, err := client.RateBooks(ctx)
	if err != nil {
		log.Fatalf("RateBooks failed: %v", err)
	}

	// done is a channel we close when the receive goroutine finishes.
	// Channels are Go's primary tool for synchronising goroutines.
	done := make(chan struct{})

	// Goroutine: receive summaries as the server sends them.
	// This runs CONCURRENTLY with the send loop below.
	go func() {
		defer close(done) // signal the main goroutine when we exit
		for {
			summary, err := stream.Recv()
			if err == io.EOF {
				return // server finished; normal exit
			}
			if err != nil {
				log.Printf("RateBooks recv error: %v", err)
				return
			}
			fmt.Printf("  Book %s: avg=%.2f over %d rating(s)\n",
				summary.Id, summary.Average, summary.TotalRatings)
		}
	}()

	// Send loop: runs on the main goroutine while the goroutine above receives.
	ratings := []struct {
		id     string
		rating float32
	}{
		{"1", 4.5}, {"2", 3.0}, {"3", 5.0},
		{"1", 4.0}, {"3", 4.8}, {"2", 4.5},
	}

	for _, r := range ratings {
		if err := stream.Send(&pb.RateBookRequest{Id: r.id, Rating: r.rating}); err != nil {
			log.Fatalf("Send failed: %v", err)
		}
	}

	// CloseSend tells the server we won't send any more messages.
	// The server's Recv() will return io.EOF, triggering its return nil.
	stream.CloseSend()

	// Wait for the receive goroutine to drain all remaining summaries.
	// <-done blocks until the goroutine closes the channel.
	<-done
}

// ─────────────────────────────────────────────────────────────────────────────
// Main
// ─────────────────────────────────────────────────────────────────────────────

func main() {
	// grpc.NewClient() creates the connection (channel).
	// insecure.NewCredentials() disables TLS – fine for localhost.
	// The connection is lazy: it dials on the first RPC call.
	//
	// Python equivalent:
	//   channel = grpc.insecure_channel("localhost:50051")
	conn, err := grpc.NewClient(serverAddr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		log.Fatalf("could not connect: %v", err)
	}
	defer conn.Close() // close when main() returns

	// NewBookStoreClient wraps the connection with the generated stub.
	// Python equivalent:  stub = bookstore_pb2_grpc.BookStoreStub(channel)
	client := pb.NewBookStoreClient(conn)

	demoUnary(client)
	demoServerStreaming(client)
	demoClientStreaming(client)
	demoBidiStreaming(client)

	fmt.Println("\nDone.")
}
