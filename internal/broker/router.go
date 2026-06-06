package broker

import (
	"sync"

	"github.com/JoseTheodoro/fig/internal/mqtt"
)

type router struct {
	mu      sync.RWMutex
	clients map[string]*clientSession
	topics  map[string]map[string]*clientSession
}

func newRouter() *router {
	return &router{
		clients: make(map[string]*clientSession),
		topics:  make(map[string]map[string]*clientSession),
	}
}

func (r *router) addClient(id string, session *clientSession) {
	r.mu.Lock()
	defer r.mu.Unlock()

	if previous := r.clients[id]; previous != nil {
		_ = previous.conn.Close()
	}

	r.clients[id] = session
}

func (r *router) removeClient(session *clientSession) {
	r.mu.Lock()
	defer r.mu.Unlock()

	current := r.clients[session.clientID]
	if current != session {
		return
	}

	delete(r.clients, session.clientID)

	for topic, subscribers := range r.topics {
		delete(subscribers, session.clientID)

		if len(subscribers) == 0 {
			delete(r.topics, topic)
		}
	}
}

func (r *router) subscribe(topic string, session *clientSession) {
	r.mu.Lock()
	defer r.mu.Unlock()

	if r.topics[topic] == nil {
		r.topics[topic] = make(map[string]*clientSession)
	}

	r.topics[topic][session.clientID] = session
}

func (r *router) publish(packet *mqtt.Publish) error {
	r.mu.RLock()
	subscribers := make([]*clientSession, 0, len(r.topics[packet.Topic]))
	for _, subscriber := range r.topics[packet.Topic] {
		subscribers = append(subscribers, subscriber)
	}

	r.mu.RUnlock()

	for _, subscriber := range subscribers {
		if err := subscriber.writePacket(packet); err != nil {
			return err
		}
	}

	return nil
}
