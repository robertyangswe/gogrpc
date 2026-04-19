/*
gRPC Bookstore Server
=====================
Demonstrates all four gRPC communication patterns in Go:

  1. Unary            – GetBook
  2. Server-streaming – ListBooks
  3. Client-streaming – AddBooks
  4. Bidirectional    – RateBooks

Go differences from Python:
  - No ThreadPoolExecutor: Go's goroutine scheduler handles concurrency automatically.
    Each incoming RPC runs in its own goroutine (goroutines are very cheap – you can
    have millions of them, unlike OS threads).
  - Error signalling: instead of context.set_code() / context.set_details(), return a
    status.Error() value. The framework reads the returned error and sends it to the client.
  - Streaming: instead of yield, call stream.Send(msg). Instead of iterating a generator,
    call stream.Recv() in a loop until io.EOF.
  - Thread safety: unlike Python's GIL, Go truly runs code in parallel, so you MUST
    protect shared state with a sync.Mutex or sync.RWMutex.
*/

package main

import (
	"context"
	"fmt"
	"io"
	"log"
	"net"
	"strings"
	"sync"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	// Import the generated package with an alias "pb" (short for protobuf).
	// This is a Go convention when the package name is long or generic.
	pb "gogrpc/generated/bookstore"
)

// ─────────────────────────────────────────────────────────────────────────────
// In-memory "database"
// ─────────────────────────────────────────────────────────────────────────────

// sync.RWMutex allows many concurrent readers OR one writer at a time.
// RLock / RUnlock for reads; Lock / Unlock for writes.
var (
	booksMu sync.RWMutex
	books   = map[string]*pb.Book{
		"1": {Id: "1", Title: "Clean Code", Author: "Robert Martin", Price: 39.99, Year: 2008},
		"2": {Id: "2", Title: "The Pragmatic Programmer", Author: "David Thomas", Price: 49.99, Year: 1999},
		"3": {Id: "3", Title: "Designing Data-Intensive Applications", Author: "Martin Kleppmann", Price: 59.99, Year: 2017},
		"4": {Id: "4", Title: "Structure and Interpretation of Computer Programs", Author: "Harold Abelson", Price: 29.99, Year: 1996},
	}

	ratingsMu sync.Mutex
	ratings   = map[string][]float32{}
)

// ─────────────────────────────────────────────────────────────────────────────
// Server struct
// ─────────────────────────────────────────────────────────────────────────────

// bookStoreServer holds our RPC implementations.
// Embedding pb.UnimplementedBookStoreServer is REQUIRED by the generated code –
// it provides default "not implemented" versions of every method so that adding
// a new RPC to the .proto does not break the build until you implement it.
type bookStoreServer struct {
	pb.UnimplementedBookStoreServer
}

// ── 1. Unary RPC ─────────────────────────────────────────────────────────────

// GetBook: client sends one GetBookRequest, server returns one Book (or an error).
//
// Python equivalent:
//
//	def GetBook(self, request, context):
//	    book = BOOKS.get(request.id)
//	    if not book:
//	        context.set_code(grpc.StatusCode.NOT_FOUND)
//	        return bookstore_pb2.Book()
//	    return book
//
// Go differences:
//   - Returns (value, error) – idiomatic Go error handling.
//   - status.Errorf() creates a typed gRPC error the framework sends to the client.
//   - No separate `context` object for error codes; the error IS the status.
func (s *bookStoreServer) GetBook(ctx context.Context, req *pb.GetBookRequest) (*pb.Book, error) {
	log.Printf("[SERVER] GetBook | id=%s", req.Id)

	booksMu.RLock()
	book, ok := books[req.Id]
	booksMu.RUnlock()

	if !ok {
		// status.Errorf creates an error with a gRPC status code + message.
		// The client receives this as an *status.Status that it can inspect.
		return nil, status.Errorf(codes.NotFound, "book with id %q not found", req.Id)
	}
	return book, nil
}

// ── 2. Server-streaming RPC ───────────────────────────────────────────────────

// ListBooks: client sends one request; server sends multiple Book messages back.
//
// Python equivalent:
//
//	def ListBooks(self, request, context):
//	    for book in BOOKS.values():
//	        yield book          # ← yield sends a message
//
// Go equivalent: call stream.Send(book) instead of yield.
// The method signature changes: second argument is a stream object, not a context.
func (s *bookStoreServer) ListBooks(req *pb.ListBooksRequest, stream pb.BookStore_ListBooksServer) error {
	log.Printf("[SERVER] ListBooks | author_filter=%q", req.AuthorFilter)

	booksMu.RLock()
	defer booksMu.RUnlock()

	for _, book := range books {
		// stream.Context().Err() is non-nil if the client cancelled or timed out.
		// This is the equivalent of Python's context.is_active() == False.
		if stream.Context().Err() != nil {
			log.Println("[SERVER] Client cancelled ListBooks stream")
			return nil
		}

		if req.AuthorFilter != "" &&
			!strings.Contains(strings.ToLower(book.Author), strings.ToLower(req.AuthorFilter)) {
			continue
		}

		log.Printf("[SERVER]   streaming book id=%s", book.Id)
		time.Sleep(100 * time.Millisecond) // simulate DB / network latency

		// stream.Send() writes one message to the HTTP/2 stream.
		// The client's stream.Recv() call on the other end will receive it.
		if err := stream.Send(book); err != nil {
			return err // client disconnected or stream broke
		}
	}
	return nil // returning nil signals a clean end-of-stream to the client
}

// ── 3. Client-streaming RPC ───────────────────────────────────────────────────

// AddBooks: client sends many AddBookRequest messages; server replies with one summary.
//
// Python equivalent:
//
//	def AddBooks(self, request_iterator, context):
//	    for req in request_iterator:
//	        BOOKS[req.book.id] = req.book
//	    return AddBookResponse(success=True, ...)
//
// Go equivalent: call stream.Recv() in a loop until err == io.EOF.
// When done, call stream.SendAndClose() to send the one response and close the stream.
func (s *bookStoreServer) AddBooks(stream pb.BookStore_AddBooksServer) error {
	added, skipped := 0, 0

	for {
		// stream.Recv() blocks until the next message arrives or the stream ends.
		req, err := stream.Recv()
		if err == io.EOF {
			// io.EOF means the client called CloseAndRecv() – no more messages.
			break
		}
		if err != nil {
			return err
		}

		book := req.Book
		booksMu.Lock()
		if _, exists := books[book.Id]; exists {
			log.Printf("[SERVER] AddBooks: book id=%s already exists, skipping", book.Id)
			skipped++
		} else {
			books[book.Id] = book
			log.Printf("[SERVER] AddBooks: added %q (id=%s)", book.Title, book.Id)
			added++
		}
		booksMu.Unlock()
	}

	msg := fmt.Sprintf("Added %d book(s), skipped %d duplicate(s).", added, skipped)
	log.Printf("[SERVER] AddBooks complete | %s", msg)

	// SendAndClose sends the single response message AND closes the stream.
	// This is the server-side equivalent of the client's CloseAndRecv().
	return stream.SendAndClose(&pb.AddBookResponse{Success: true, Message: msg})
}

// ── 4. Bidirectional-streaming RPC ────────────────────────────────────────────

// RateBooks: both sides stream simultaneously.
//
// Python equivalent:
//
//	def RateBooks(self, request_iterator, context):
//	    for req in request_iterator:
//	        RATINGS[req.id].append(req.rating)
//	        yield RatingSummary(...)
//
// In Go, the same stream object is used for both sending and receiving.
// Recv() to read from client; Send() to write back.
// The framework handles the HTTP/2 multiplexing so both directions are concurrent.
func (s *bookStoreServer) RateBooks(stream pb.BookStore_RateBooksServer) error {
	for {
		req, err := stream.Recv()
		if err == io.EOF {
			return nil // client finished sending
		}
		if err != nil {
			return err
		}

		booksMu.RLock()
		_, exists := books[req.Id]
		booksMu.RUnlock()

		if !exists {
			return status.Errorf(codes.NotFound, "book %q not found", req.Id)
		}

		ratingsMu.Lock()
		ratings[req.Id] = append(ratings[req.Id], req.Rating)
		all := ratings[req.Id]
		var sum float32
		for _, r := range all {
			sum += r
		}
		avg := sum / float32(len(all))
		total := int32(len(all))
		ratingsMu.Unlock()

		log.Printf("[SERVER] RateBooks: book=%s new_rating=%.1f avg=%.2f total=%d",
			req.Id, req.Rating, avg, total)

		if err := stream.Send(&pb.RatingSummary{
			Id:           req.Id,
			Average:      avg,
			TotalRatings: total,
		}); err != nil {
			return err
		}
	}
}

// ─────────────────────────────────────────────────────────────────────────────
// Server bootstrap
// ─────────────────────────────────────────────────────────────────────────────

func main() {
	addr := ":50051"

	// net.Listen creates the TCP socket. grpc.NewServer() creates the gRPC server.
	// Unlike Python, there is no ThreadPoolExecutor – Go's goroutine scheduler
	// handles concurrency automatically. Each RPC gets its own goroutine.
	lis, err := net.Listen("tcp", addr)
	if err != nil {
		log.Fatalf("failed to listen on %s: %v", addr, err)
	}

	grpcServer := grpc.NewServer()

	// Register our implementation. The generated RegisterBookStoreServer function
	// is the equivalent of Python's add_BookStoreServicer_to_server().
	pb.RegisterBookStoreServer(grpcServer, &bookStoreServer{})

	log.Printf("[SERVER] Listening on %s", addr)

	// Serve blocks until the process receives a signal (Ctrl-C) or crashes.
	// For graceful shutdown, use grpcServer.GracefulStop() in a signal handler.
	if err := grpcServer.Serve(lis); err != nil {
		log.Fatalf("failed to serve: %v", err)
	}
}
