package main

import (
	"bufio"
	"fmt"
	"log"
	"net/rpc"
	"os"
	"os/signal"
	"syscall"
	"time"
)

// ChatClient represents a chat client
type ChatClient struct {
	userID     string
	client     *rpc.Client
	stopCh     chan struct{}
	pollTicker *time.Ticker
}

// NewChatClient creates a new chat client
func NewChatClient(serverAddr, userID string) (*ChatClient, error) {
	client, err := rpc.Dial("tcp", serverAddr)
	if err != nil {
		return nil, fmt.Errorf("failed to connect to server: %v", err)
	}
	
	cc := &ChatClient{
		userID:     userID,
		client:     client,
		stopCh:     make(chan struct{}),
		pollTicker: time.NewTicker(100 * time.Millisecond), // Poll every 100ms for real-time feel
	}
	
	// Join the chat
	var resp JoinResponse
	err = client.Call("ChatServer.Join", JoinRequest{UserID: userID}, &resp)
	if err != nil {
		client.Close()
		return nil, fmt.Errorf("failed to join: %v", err)
	}
	
	if !resp.Success {
		client.Close()
		return nil, fmt.Errorf("join failed: %s", resp.Message)
	}
	
	fmt.Println(resp.Message)
	
	return cc, nil
}

// Start begins polling for messages and notifications
func (cc *ChatClient) Start() {
	// Start goroutine for polling messages
	go cc.pollMessages()
}

// pollMessages continuously polls the server for new messages and notifications
func (cc *ChatClient) pollMessages() {
	for {
		select {
		case <-cc.pollTicker.C:
			cc.fetchMessages()
		case <-cc.stopCh:
			return
		}
	}
}

// fetchMessages retrieves and displays pending messages and notifications
func (cc *ChatClient) fetchMessages() {
	var resp GetMessagesResponse
	req := GetMessagesRequest{UserID: cc.userID}
	
	err := cc.client.Call("ChatServer.GetMessages", req, &resp)
	if err != nil {
		// Silently ignore errors (connection might be temporarily unavailable)
		return
	}
	
	// Display notifications first
	for _, notify := range resp.Notifications {
		if notify.Type == "join" {
			fmt.Printf(">>> User %s joined\n", notify.UserID)
		} else if notify.Type == "leave" {
			fmt.Printf(">>> User %s left\n", notify.UserID)
		}
	}
	
	// Display messages
	for _, msg := range resp.Messages {
		fmt.Printf("[%s] %s: %s\n", 
			msg.Time.Format("15:04:05"), 
			msg.UserID, 
			msg.Content)
	}
}

// SendMessage sends a message to the server
func (cc *ChatClient) SendMessage(content string) error {
	msg := Message{
		UserID:  cc.userID,
		Content: content,
		Time:    time.Now(),
	}
	
	var resp bool
	err := cc.client.Call("ChatServer.SendMessage", msg, &resp)
	if err != nil {
		return err
	}
	
	if !resp {
		return fmt.Errorf("failed to send message")
	}
	
	return nil
}

// Close closes the client connection
func (cc *ChatClient) Close() error {
	cc.pollTicker.Stop()
	close(cc.stopCh)
	
	var resp bool
	err := cc.client.Call("ChatServer.Leave", cc.userID, &resp)
	if err != nil {
		return err
	}
	
	return cc.client.Close()
}

func main() {
	if len(os.Args) < 3 {
		fmt.Println("Usage: go run client.go <server_address> <user_id>")
		fmt.Println("Example: go run client.go localhost:8080 Alice")
		os.Exit(1)
	}
	
	serverAddr := os.Args[1]
	userID := os.Args[2]
	
	client, err := NewChatClient(serverAddr, userID)
	if err != nil {
		log.Fatal(err)
	}
	defer client.Close()
	
	// Start polling for messages and notifications
	client.Start()
	
	// Handle graceful shutdown
	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, os.Interrupt, syscall.SIGTERM)
	
	// Read messages from stdin in a goroutine
	go func() {
		scanner := bufio.NewScanner(os.Stdin)
		for {
			fmt.Print("> ")
			if !scanner.Scan() {
				break
			}
			
			input := scanner.Text()
			if input == "/quit" {
				sigCh <- os.Interrupt
				return
			}
			
			if input != "" {
				err := client.SendMessage(input)
				if err != nil {
					log.Printf("Error sending message: %v", err)
				}
			}
		}
	}()
	
	// Wait for interrupt signal
	<-sigCh
	fmt.Println("\nDisconnecting...")
}
