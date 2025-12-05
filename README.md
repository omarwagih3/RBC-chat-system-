# RPC Chat System

This is a Go-based RPC chat system I built that lets multiple users chat together in real time. It handles messages, join/leave notifications, and concurrency behind the scenes to keep everything fast and smooth.

## What the System Does

* **Real‑time chat** — When someone sends a message, everyone else gets it instantly.
* **No message echo** — You don’t receive your own message back.
* **Join & leave alerts** — If a user joins or exits, everyone gets notified.
* **Fully concurrent** — Goroutines and channels keep everything responsive.
* **Thread‑safe** — Shared data like the clients list is protected with Mutex locks.

## How It Works (In Simple Terms)

### **Server (**``**)**

* Manages all connected clients safely using `sync.RWMutex`.
* Uses three main channels:

  * `broadcastCh` → for normal messages
  * `joinCh` → announces new users
  * `leaveCh` → announces when someone disconnects
* A dedicated broadcaster goroutine listens to these channels and sends updates to all other clients.
* Each client gets its own message and notification queues.

### **Client (**``**)**

* Connects to the server through RPC.
* Every 100ms it polls the server for new messages or notifications.
* Runs separate goroutines for:

  * Checking for new messages
  * Reading user input
* Cleanly disconnects when you type `/quit`.

## 🚀 How to Run It

### **Start the Server**

```bash
go run server.go
```

The server listens on `localhost:8080`.

### **Start Clients**

Open multiple terminals:

```bash
# Client 1
go run client.go localhost:8080 Alice

# Client 2
go run client.go localhost:8080 Bob

# Client 3
go run client.go localhost:8080 Charlie
```

### **Chat Usage**

1. Type your message and hit Enter.
2. You'll instantly see messages from other users.
3. Join/leave alerts show like this:

   * `>>> User [ID] joined`
   * `>>> User [ID] left`
4. Type `/quit` to exit.

## ⚙️ Concurrency Breakdown

### **Goroutines**

* One for broadcasting messages on the server.
* One per client connection.
* One for client polling.

### **Channels Used**

* `broadcastCh` → normal chat messages
* `joinCh` → someone joined
* `leaveCh` → someone left

All channels are buffered (size 100) so the system doesn't slow down.

### **Mutex Safety**

* The server uses an `RWMutex` to safely read/write the clients map.
* Each client has its own `QueueMux` to keep its message queues safe.

## 🔄 How Messages Actually Move

1. The client calls `SendMessage`.
2. Server pushes it to `broadcastCh`.
3. Broadcaster picks it up and sends it to every other client's queue.
4. Clients poll every 100ms and display new messages.

## 📦 Requirements

* Go 1.21+

## 🛠️ Build Commands

```bash
go build -o server server.go
go build -o client client.go
```

Run them with:

```bash
./server
./client localhost:8080 Alice
```
