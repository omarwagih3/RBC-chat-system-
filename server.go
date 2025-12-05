package main

import (
	"fmt"
	"log"
	"net"
	"net/rpc"
	"sync"
	"time"
)

// Message represents a chat message
type Message struct {
	UserID  string
	Content string
	Time    time.Time
}

// Notification represents a join/leave notification
type Notification struct {
	Type   string // "join" or "leave"
	UserID string
	Time   time.Time
}

// JoinRequest represents a client joining request
type JoinRequest struct {
	UserID string
}

// JoinResponse represents the response to a join request
type JoinResponse struct {
	Success bool
	Message string
}

// GetMessagesRequest represents a request to get pending messages
type GetMessagesRequest struct {
	UserID string
}

// GetMessagesResponse contains pending messages and notifications
type GetMessagesResponse struct {
	Messages      []Message
	Notifications []Notification
}

// ChatServer handles RPC calls and manages clients
type ChatServer struct {
	clients     map[string]*ClientConnection
	clientsMux  sync.RWMutex
	broadcastCh chan Message
	joinCh      chan JoinRequest
	leaveCh     chan string
}

// ClientConnection represents a connected client
type ClientConnection struct {
	UserID        string
	MessageQueue  []Message
	NotifyQueue   []Notification
	QueueMux      sync.Mutex
}

// NewChatServer creates a new chat server instance
func NewChatServer() *ChatServer {
	return &ChatServer{
		clients:     make(map[string]*ClientConnection),
		broadcastCh: make(chan Message, 100),
		joinCh:      make(chan JoinRequest, 100),
		leaveCh:     make(chan string, 100),
	}
}

// Join allows a client to join the chat
func (cs *ChatServer) Join(req JoinRequest, resp *JoinResponse) error {
	cs.clientsMux.Lock()
	
	// Check if user already exists
	if _, exists := cs.clients[req.UserID]; exists {
		cs.clientsMux.Unlock()
		resp.Success = false
		resp.Message = fmt.Sprintf("User %s already exists", req.UserID)
		return nil
	}
	
	// Create new client connection
	client := &ClientConnection{
		UserID:       req.UserID,
		MessageQueue: make([]Message, 0),
		NotifyQueue:  make([]Notification, 0),
	}
	
	cs.clients[req.UserID] = client
	cs.clientsMux.Unlock()
	
	// Notify all other clients about the new join
	cs.joinCh <- req
	
	resp.Success = true
	resp.Message = fmt.Sprintf("User %s joined successfully", req.UserID)
	return nil
}

// Leave allows a client to leave the chat
func (cs *ChatServer) Leave(userID string, resp *bool) error {
	cs.clientsMux.Lock()
	if _, exists := cs.clients[userID]; exists {
		delete(cs.clients, userID)
		cs.clientsMux.Unlock()
		
		// Notify all other clients about the leave
		cs.leaveCh <- userID
		*resp = true
	} else {
		cs.clientsMux.Unlock()
		*resp = false
	}
	return nil
}

// SendMessage allows a client to send a message
func (cs *ChatServer) SendMessage(msg Message, resp *bool) error {
	cs.clientsMux.RLock()
	_, exists := cs.clients[msg.UserID]
	cs.clientsMux.RUnlock()
	
	if !exists {
		*resp = false
		return fmt.Errorf("user %s not found", msg.UserID)
	}
	
	msg.Time = time.Now()
	cs.broadcastCh <- msg
	*resp = true
	return nil
}

// GetMessages retrieves pending messages and notifications for a client
func (cs *ChatServer) GetMessages(req GetMessagesRequest, resp *GetMessagesResponse) error {
	cs.clientsMux.RLock()
	client, exists := cs.clients[req.UserID]
	cs.clientsMux.RUnlock()
	
	if !exists {
		return fmt.Errorf("user %s not found", req.UserID)
	}
	
	client.QueueMux.Lock()
	defer client.QueueMux.Unlock()
	
	// Copy messages and notifications
	resp.Messages = make([]Message, len(client.MessageQueue))
	copy(resp.Messages, client.MessageQueue)
	
	resp.Notifications = make([]Notification, len(client.NotifyQueue))
	copy(resp.Notifications, client.NotifyQueue)
	
	// Clear the queues
	client.MessageQueue = client.MessageQueue[:0]
	client.NotifyQueue = client.NotifyQueue[:0]
	
	return nil
}

// broadcastMessage sends a message to all clients except the sender
func (cs *ChatServer) broadcastMessage(msg Message) {
	cs.clientsMux.RLock()
	defer cs.clientsMux.RUnlock()
	
	for userID, client := range cs.clients {
		if userID != msg.UserID {
			client.QueueMux.Lock()
			client.MessageQueue = append(client.MessageQueue, msg)
			client.QueueMux.Unlock()
		}
	}
}

// broadcastJoin notifies all clients about a new user joining
func (cs *ChatServer) broadcastJoin(userID string) {
	cs.clientsMux.RLock()
	defer cs.clientsMux.RUnlock()
	
	notify := Notification{
		Type:   "join",
		UserID: userID,
		Time:   time.Now(),
	}
	
	for id, client := range cs.clients {
		if id != userID {
			client.QueueMux.Lock()
			client.NotifyQueue = append(client.NotifyQueue, notify)
			client.QueueMux.Unlock()
		}
	}
}

// broadcastLeave notifies all clients about a user leaving
func (cs *ChatServer) broadcastLeave(userID string) {
	cs.clientsMux.RLock()
	defer cs.clientsMux.RUnlock()
	
	notify := Notification{
		Type:   "leave",
		UserID: userID,
		Time:   time.Now(),
	}
	
	for id, client := range cs.clients {
		if id != userID {
			client.QueueMux.Lock()
			client.NotifyQueue = append(client.NotifyQueue, notify)
			client.QueueMux.Unlock()
		}
	}
}

// startBroadcaster runs the broadcaster goroutine
func (cs *ChatServer) startBroadcaster() {
	for {
		select {
		case msg := <-cs.broadcastCh:
			cs.broadcastMessage(msg)
		case joinReq := <-cs.joinCh:
			cs.broadcastJoin(joinReq.UserID)
		case userID := <-cs.leaveCh:
			cs.broadcastLeave(userID)
		}
	}
}

func main() {
	server := NewChatServer()
	
	// Register RPC server
	rpc.Register(server)
	rpc.HandleHTTP()
	
	// Start broadcaster goroutine
	go server.startBroadcaster()
	
	// Listen on TCP port
	listener, err := net.Listen("tcp", ":8080")
	if err != nil {
		log.Fatal("Listen error:", err)
	}
	
	fmt.Println("Chat server started on :8080")
	fmt.Println("Waiting for clients...")
	
	// Accept connections
	for {
		conn, err := listener.Accept()
		if err != nil {
			log.Printf("Accept error: %v", err)
			continue
		}
		
		// Handle each connection in a separate goroutine
		go rpc.ServeConn(conn)
	}
}

