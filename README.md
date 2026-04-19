# Go gRPC – Complete Walkthrough

A minimal but complete gRPC server/client in Go that shows **all four RPC communication patterns** using the same fictional bookstore API as the Python tutorial.

> **Coming from `pygrpc`?** Every section has a Python-to-Go comparison so you can map what you already know directly to Go syntax.

---

## Table of Contents

1. [What is gRPC? (quick recap)](#1-what-is-grpc-quick-recap)
2. [How Go Handles Concurrency Differently](#2-how-go-handles-concurrency-differently)
3. [The Four RPC Patterns](#3-the-four-rpc-patterns)
4. [Project Structure](#4-project-structure)
5. [Protocol Buffers – the .proto File](#5-protocol-buffers--the-proto-file)
6. [Code Generation](#6-code-generation)
7. [The Server](#7-the-server)
8. [The Client](#8-the-client)
9. [Quick Start](#9-quick-start)
10. [Python → Go Cheat Sheet](#10-python--go-cheat-sheet)
11. [Key Concepts Glossary](#11-key-concepts-glossary)

---

## 1. What is gRPC? (quick recap)

Same as in the Python tutorial. gRPC calls a function on a remote machine over HTTP/2 using Protobuf as the wire format. The `.proto` file is the contract; code generation produces language-specific stubs from it.

```
Your code           Network         Remote server
─────────────────   ──────────►   ─────────────────
client.GetBook(req) ─── HTTP/2 ──►  GetBook(req)
book, err := ...    ◄─── HTTP/2 ──  return book, nil
```

---

## 2. How Go Handles Concurrency Differently

This is the biggest conceptual shift from Python.

### Python (pygrpc)

```python
server = grpc.server(concurrent.futures.ThreadPoolExecutor(max_workers=10))
```

Python's gRPC creates a pool of OS threads. Each RPC runs on one thread. The GIL limits true parallelism, but I/O-bound RPCs can overlap.

### Go (gogrpc)

```go
grpcServer := grpc.NewServer()   // no thread pool needed
```

Go uses **goroutines** – tiny user-space "threads" managed by the Go runtime. They start at ~2 KB of stack (vs. ~1 MB for an OS thread) so you can run **millions** of them. The Go gRPC library automatically puts each incoming RPC in its own goroutine.

Consequence: **you must protect shared data with a mutex** because goroutines truly run in parallel on multiple CPU cores. Python's GIL made this optional; Go's goroutines do not.

```go
var mu sync.RWMutex
var books = map[string]*pb.Book{...}

// Reading (many readers allowed simultaneously)
mu.RLock()
book := books[id]
mu.RUnlock()

// Writing (exclusive)
mu.Lock()
books[book.Id] = book
mu.Unlock()
```

### Goroutines vs Threads vs Python coroutines

| | Python thread | Python asyncio | Go goroutine |
|---|---|---|---|
| Cost | ~1 MB stack | very low | ~2 KB stack |
| True parallelism | limited by GIL | no | yes |
| Syntax | `Thread(target=fn)` | `async def fn` / `await` | `go fn()` |
| Communication | shared state + lock | `asyncio.Queue` | **channels** |

---

## 3. The Four RPC Patterns

Same patterns, same proto, different Go idioms:

```
Pattern                  Client sends     Server sends     .proto syntax
───────────────────────  ───────────────  ───────────────  ─────────────────────────────────────
1. Unary                 one message      one message      rpc Foo (Req)        returns (Res)
2. Server-streaming      one message      many messages    rpc Foo (Req)        returns (stream Res)
3. Client-streaming      many messages    one message      rpc Foo (stream Req) returns (Res)
4. Bidirectional (bidi)  many messages    many messages    rpc Foo (stream Req) returns (stream Res)
```

---

## 4. Project Structure

```
gogrpc/
├── protos/
│   └── bookstore.proto           # The service contract (source of truth) – identical to pygrpc
├── generated/
│   └── bookstore/
│       ├── bookstore.pb.go       # Message structs (auto-generated) – DO NOT EDIT
│       └── bookstore_grpc.pb.go  # Client stub + Server interface (auto-generated) – DO NOT EDIT
├── server/
│   └── main.go                   # Your server implementation
├── client/
│   └── main.go                   # Your client demo
├── generate_proto.sh             # Re-generate generated/ from .proto
└── go.mod                        # Go module definition (like requirements.txt + setup.py)
```

**Never edit files in `generated/`** – they are overwritten every time you run `generate_proto.sh`.

### go.mod vs requirements.txt

| Python | Go |
|--------|-----|
| `requirements.txt` | `go.mod` + `go.sum` |
| `pip install` | `go mod tidy` |
| `.venv/` | module cache at `$GOPATH/pkg/mod` (shared across projects) |

---

## 5. Protocol Buffers – the `.proto` File

The `.proto` is **identical** to the Python tutorial with one addition:

```protobuf
option go_package = "gogrpc/generated/bookstore";
//                   ^^^^^^^  ^^^^^^^^^^^^^^^^^^
//                   module   output directory
//                   (go.mod) (where .pb.go files land)
```

This tells `protoc-gen-go` which Go import path the generated package will live at.

---

## 6. Code Generation

`protoc` with two Go plugins generates two files:

```
bookstore.pb.go       – one Go struct per message (Book, GetBookRequest, …)
bookstore_grpc.pb.go  – BookStoreClient (stub) + BookStoreServer (interface)
```

### Setup (once per machine)

```bash
# Install protoc (the compiler)
brew install protobuf          # macOS
# apt install protobuf-compiler  # Ubuntu/Debian

# Install the two Go plugins
go install google.golang.org/protobuf/cmd/protoc-gen-go@latest
go install google.golang.org/grpc/cmd/protoc-gen-go-grpc@latest

# Add Go's bin directory to PATH so protoc can find the plugins
export PATH="$PATH:$(go env GOPATH)/bin"
# Add the above line to ~/.zshrc or ~/.bashrc to make it permanent
```

### Generate

```bash
bash generate_proto.sh
```

Under the hood:

```bash
protoc \
  --proto_path=protos \
  --go_out=. --go_opt=module=gogrpc \
  --go-grpc_out=. --go-grpc_opt=module=gogrpc \
  protos/bookstore.proto
```

| Flag | Meaning |
|------|---------|
| `--proto_path` | Where to find `.proto` files |
| `--go_out` | Root dir for `bookstore.pb.go` |
| `--go_opt=module=gogrpc` | Strip the module prefix when computing output path |
| `--go-grpc_out` | Root dir for `bookstore_grpc.pb.go` |

Python used one plugin (`grpc_tools.protoc`); Go uses two separate plugins (`protoc-gen-go` for messages, `protoc-gen-go-grpc` for services).

---

## 7. The Server

### Bootstrap (`main()`)

```go
lis, err := net.Listen("tcp", ":50051")
grpcServer := grpc.NewServer()
pb.RegisterBookStoreServer(grpcServer, &bookStoreServer{})
grpcServer.Serve(lis)
```

Python equivalent:

```python
server = grpc.server(concurrent.futures.ThreadPoolExecutor(max_workers=10))
bookstore_pb2_grpc.add_BookStoreServicer_to_server(BookStoreServicer(), server)
server.add_insecure_port("[::]:50051")
server.start()
server.wait_for_termination()
```

Key differences:
- No thread pool – goroutines handle concurrency automatically.
- `RegisterBookStoreServer` is the Go equivalent of `add_BookStoreServicer_to_server`.
- `grpcServer.Serve(lis)` both starts and blocks (like `start()` + `wait_for_termination()`).

### Implementing the Server

You implement the `BookStoreServer` interface generated by `protoc-gen-go-grpc`:

```go
type bookStoreServer struct {
    pb.UnimplementedBookStoreServer  // REQUIRED: provides default "not implemented" methods
}
```

`UnimplementedBookStoreServer` is the Go equivalent of subclassing `BookStoreServicer` in Python. You must embed it so that adding new RPCs to the proto doesn't break your build immediately.

#### 1. Unary

```go
// Go
func (s *bookStoreServer) GetBook(ctx context.Context, req *pb.GetBookRequest) (*pb.Book, error) {
    book, ok := books[req.Id]
    if !ok {
        return nil, status.Errorf(codes.NotFound, "book %q not found", req.Id)
    }
    return book, nil
}
```

```python
# Python
def GetBook(self, request, context):
    book = BOOKS.get(request.id)
    if not book:
        context.set_code(grpc.StatusCode.NOT_FOUND)
        return bookstore_pb2.Book()
    return book
```

Key difference: Go returns `(value, error)`. The error IS the status – no separate `context` object to set codes on.

#### 2. Server-streaming

```go
// Go – call stream.Send() instead of yield
func (s *bookStoreServer) ListBooks(req *pb.ListBooksRequest, stream pb.BookStore_ListBooksServer) error {
    for _, book := range books {
        stream.Send(book)   // ← equivalent to Python's "yield book"
    }
    return nil
}
```

```python
# Python – yield sends a message
def ListBooks(self, request, context):
    for book in BOOKS.values():
        yield book
```

#### 3. Client-streaming

```go
// Go – call stream.Recv() until io.EOF, then SendAndClose
func (s *bookStoreServer) AddBooks(stream pb.BookStore_AddBooksServer) error {
    for {
        req, err := stream.Recv()
        if err == io.EOF { break }   // client is done sending
        books[req.Book.Id] = req.Book
    }
    return stream.SendAndClose(&pb.AddBookResponse{Success: true})
}
```

```python
# Python – iterate request_iterator, then return
def AddBooks(self, request_iterator, context):
    for req in request_iterator:
        BOOKS[req.book.id] = req.book
    return AddBookResponse(success=True)
```

#### 4. Bidirectional-streaming

```go
// Go – same stream object for both Recv() and Send()
func (s *bookStoreServer) RateBooks(stream pb.BookStore_RateBooksServer) error {
    for {
        req, err := stream.Recv()
        if err == io.EOF { return nil }
        // ... compute avg ...
        stream.Send(&pb.RatingSummary{...})
    }
}
```

```python
# Python – iterate requests, yield responses
def RateBooks(self, request_iterator, context):
    for req in request_iterator:
        yield RatingSummary(...)
```

### Error handling

| Python | Go |
|--------|-----|
| `context.set_code(grpc.StatusCode.NOT_FOUND)` | `return nil, status.Errorf(codes.NotFound, "...")` |
| `context.set_details("msg")` | included in `status.Errorf` format string |
| `context.abort(code, details)` | `return nil, status.Error(code, details)` |
| `context.is_active()` | `stream.Context().Err() != nil` |

### gRPC Status Codes

| Code | Meaning | HTTP equivalent |
|------|---------|----------------|
| `codes.OK` | Success | 200 |
| `codes.NotFound` | Resource doesn't exist | 404 |
| `codes.InvalidArgument` | Bad input | 400 |
| `codes.Unauthenticated` | Missing/invalid credentials | 401 |
| `codes.PermissionDenied` | Authenticated but not authorised | 403 |
| `codes.Internal` | Unexpected server error | 500 |
| `codes.Unavailable` | Server overloaded/down | 503 |

---

## 8. The Client

### Connecting

```go
conn, err := grpc.NewClient("localhost:50051",
    grpc.WithTransportCredentials(insecure.NewCredentials()))
defer conn.Close()
client := pb.NewBookStoreClient(conn)
```

Python equivalent:

```python
with grpc.insecure_channel("localhost:50051") as channel:
    stub = bookstore_pb2_grpc.BookStoreStub(channel)
```

- `conn` is the channel (HTTP/2 connection). Reuse it; don't create one per RPC.
- `insecure.NewCredentials()` disables TLS. For production, use `credentials.NewTLS(...)`.
- `defer conn.Close()` is Go's equivalent of Python's `with` block – runs when the function returns.

### Calling each pattern

```go
// 1. Unary – call returns (response, error)
book, err := client.GetBook(ctx, &pb.GetBookRequest{Id: "1"})

// 2. Server-streaming – call returns a stream; loop with Recv()
stream, _ := client.ListBooks(ctx, &pb.ListBooksRequest{})
for {
    book, err := stream.Recv()
    if err == io.EOF { break }
    fmt.Println(book.Title)
}

// 3. Client-streaming – open stream, Send each message, CloseAndRecv for response
stream, _ := client.AddBooks(ctx)
stream.Send(&pb.AddBookRequest{Book: b1})
stream.Send(&pb.AddBookRequest{Book: b2})
resp, _ := stream.CloseAndRecv()

// 4. Bidi – goroutine receives while main goroutine sends
stream, _ := client.RateBooks(ctx)
go func() {
    for { summary, err := stream.Recv(); if err == io.EOF { return }; fmt.Println(summary) }
}()
stream.Send(&pb.RateBookRequest{Id: "1", Rating: 4.5})
stream.CloseSend()
```

### Error handling

```go
_, err = client.GetBook(ctx, &pb.GetBookRequest{Id: "999"})
if err != nil {
    st, _ := status.FromError(err)
    fmt.Println(st.Code())    // codes.NotFound
    fmt.Println(st.Message()) // "book with id \"999\" not found"
}
```

Python equivalent:

```python
try:
    stub.GetBook(GetBookRequest(id="999"))
except grpc.RpcError as exc:
    print(exc.code().name)   # NOT_FOUND
    print(exc.details())     # "book with id '999' not found"
```

---

## 9. Quick Start

```bash
# 1. Install Go  (https://go.dev/dl/)
#    Verify: go version

# 2. Install protoc
brew install protobuf

# 3. Install the Go protoc plugins
go install google.golang.org/protobuf/cmd/protoc-gen-go@latest
go install google.golang.org/grpc/cmd/protoc-gen-go-grpc@latest
export PATH="$PATH:$(go env GOPATH)/bin"

# 4. Generate proto stubs
cd gogrpc
bash generate_proto.sh

# 5. Download dependencies
go mod tidy

# 6. Start the server (leave this terminal open)
go run ./server

# 7. In a second terminal, run the client
go run ./client
```

Expected client output:

```
── 1. Unary: GetBook ─────────────────────────────────────────
  Got: [1] "Clean Code" by Robert Martin ($39.99)
  Expected error – code=NotFound, details="book with id \"999\" not found"

── 2. Server-streaming: ListBooks ────────────────────────────
  [1] "Clean Code" – Robert Martin
  [2] "The Pragmatic Programmer" – David Thomas
  ...

── 3. Client-streaming: AddBooks ─────────────────────────────
  Success=true  Message="Added 2 book(s), skipped 1 duplicate(s)."

── 4. Bidirectional-streaming: RateBooks ─────────────────────
  Book 1: avg=4.50 over 1 rating(s)
  Book 2: avg=3.00 over 1 rating(s)
  ...
```

---

## 10. Python → Go Cheat Sheet

### Imports

```python
# Python
import grpc
from generated import bookstore_pb2, bookstore_pb2_grpc
```

```go
// Go
import (
    "google.golang.org/grpc"
    pb "gogrpc/generated/bookstore"
)
```

### Server setup

| Python | Go |
|--------|-----|
| `grpc.server(ThreadPoolExecutor(...))` | `grpc.NewServer()` |
| `add_BookStoreServicer_to_server(svc, server)` | `pb.RegisterBookStoreServer(server, svc)` |
| `server.add_insecure_port(addr)` + `server.start()` | `grpcServer.Serve(lis)` |
| `server.wait_for_termination()` | (built into `Serve`) |

### Server method signatures

| Pattern | Python | Go |
|---------|--------|-----|
| Unary | `def GetBook(self, request, context)` | `func (s *S) GetBook(ctx context.Context, req *pb.GetBookRequest) (*pb.Book, error)` |
| Server-stream | `def ListBooks(self, request, context)` → `yield` | `func (s *S) ListBooks(req *pb.ListBooksRequest, stream pb.BookStore_ListBooksServer) error` → `stream.Send()` |
| Client-stream | `def AddBooks(self, request_iterator, context)` → `for req in request_iterator` | `func (s *S) AddBooks(stream pb.BookStore_AddBooksServer) error` → `stream.Recv()` |
| Bidi | `def RateBooks(self, request_iterator, context)` → `for req in; yield` | `func (s *S) RateBooks(stream pb.BookStore_RateBooksServer) error` → `stream.Recv()` + `stream.Send()` |

### Client calls

| Pattern | Python | Go |
|---------|--------|-----|
| Unary | `resp = stub.GetBook(req)` | `resp, err := client.GetBook(ctx, req)` |
| Server-stream | `for item in stub.ListBooks(req)` | `s,_ := client.ListBooks(ctx, req)` then `s.Recv()` loop |
| Client-stream | `resp = stub.AddBooks(generator)` | `s,_ := client.AddBooks(ctx)` → `s.Send()` → `s.CloseAndRecv()` |
| Bidi | `for s in stub.RateBooks(generator)` | `s,_ := client.RateBooks(ctx)` → goroutine `s.Recv()` + main `s.Send()` → `s.CloseSend()` |

### Error handling

| Python | Go |
|--------|-----|
| `context.set_code(grpc.StatusCode.NOT_FOUND)` | `return nil, status.Errorf(codes.NotFound, "msg")` |
| `except grpc.RpcError as e: e.code()` | `st, _ := status.FromError(err); st.Code()` |

---

## 11. Key Concepts Glossary

| Term | Definition |
|------|-----------|
| **Protobuf** | Binary serialisation format. Smaller and faster than JSON; schema required. |
| **`.proto` file** | The contract. Defines messages and service methods. Both sides are generated from it. |
| **`protoc`** | The Protocol Buffer compiler. |
| **`protoc-gen-go`** | Plugin that generates message structs (`bookstore.pb.go`). |
| **`protoc-gen-go-grpc`** | Plugin that generates client stub + server interface (`bookstore_grpc.pb.go`). |
| **Stub / Client** | Auto-generated client. `pb.NewBookStoreClient(conn)` returns it. |
| **Server interface** | `pb.BookStoreServer` – the interface you implement. |
| **`UnimplementedBookStoreServer`** | Embed this in your server struct. Provides default "not implemented" responses for any RPC you haven't written yet. |
| **Goroutine** | `go fn()` – lightweight concurrent function. The gRPC library runs each RPC in its own goroutine. |
| **Channel** | `make(chan T)` – Go's typed pipe for passing values between goroutines. Used in the bidi demo to wait for the recv goroutine. |
| **`sync.RWMutex`** | Reader-writer lock. Multiple goroutines can hold `RLock` simultaneously; only one can hold `Lock`. |
| **`io.EOF`** | Signals end-of-stream in `stream.Recv()`. Not an error – it means the sender closed cleanly. |
| **`context.Context`** | Carries deadlines, cancellation signals, and request-scoped values. Every gRPC call takes one. |
| **`defer`** | Schedules a function call for when the surrounding function returns. Used for cleanup (`conn.Close()`, `mu.Unlock()`, etc.). |
| **`go.mod`** | Declares the module name and dependencies. Run `go mod tidy` to sync. |
