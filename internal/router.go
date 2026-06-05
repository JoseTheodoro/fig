package internal

import (
	"fmt"
	"net"
	"sync"
)

type Client struct {
	ID   string
	Conn net.Conn
}

type Router struct {
	mu      sync.RWMutex
	clients map[string]*Client
	subs    map[string]map[string]*Client
}

func NewRouter() *Router {
	return &Router{
		clients: make(map[string]*Client),
		subs:    make(map[string]map[string]*Client),
	}
}

func (r *Router) AddClient(c *Client) {
	r.mu.Lock()
	defer r.mu.Unlock()

	if oldclient, exists := r.clients[c.ID]; exists {
		fmt.Printf("closing connection %s\n", oldclient.ID)
		oldclient.Conn.Close()
	}
	r.clients[c.ID] = c
	fmt.Printf("client %s registred. Total: %d\n", c.ID, len(r.clients))
}

func (r *Router) RemoveClient(clientID string) {
	r.mu.Lock()
	defer r.mu.Unlock()

	delete(r.clients, clientID)
	fmt.Printf("client %s removed. Total: %d\n", clientID, len(r.clients))
}

func (r *Router) GetClient(clientID string) (*Client, bool) {
	r.mu.RLock()
	defer r.mu.RUnlock()

	c, exists := r.clients[clientID]
	return c, exists
}

func (r *Router) Subscribe(topic string, client *Client) {
	r.mu.Lock()
	defer r.mu.Unlock()

	if r.subs[topic] == nil {
		r.subs[topic] = make(map[string]*Client)
	}

	r.subs[topic][client.ID] = client
	fmt.Printf("Client [%s] subscribed topic: %s\n", client.ID, topic)

}

func (r *Router) Broadcast(publishPacket *PublishPacket) {
	r.mu.RLock()
	defer r.mu.RUnlock()

	subscribers, exists := r.subs[publishPacket.TopicName]
	if !exists || len(subscribers) == 0 {
		// protocolo MQTT espera esse comportamento
		return
	}

	message := publishPacket.Encode()

	for clientID, client := range subscribers {
		_, err := client.Conn.Write(message)
		if err != nil {
			fmt.Printf("error to send message to %s: %v\n", clientID, err)
			continue
			// poderia desconectar o client?
		}

		fmt.Printf("Broadcast message to %s\n", clientID)

	}

}
