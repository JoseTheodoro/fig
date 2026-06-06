package client

import (
	"context"
	"fmt"
	"net"
	"sync"
	"time"

	"github.com/JoseTheodoro/fig/internal/mqtt"
)

type Client struct {
	address  string
	clientID string

	mu      sync.Mutex
	conn    net.Conn
	writeMu sync.Mutex
}

func New(options ...Option) *Client {
	client := &Client{
		address: ":1883",
	}

	for _, option := range options {
		option(client)
	}

	return client

}

func (c *Client) Connect(ctx context.Context) error {

	if c.clientID == "" {
		return fmt.Errorf("client ID is required")
	}

	dialer := net.Dialer{}

	conn, err := dialer.DialContext(ctx, "tcp", c.address)
	if err != nil {
		return fmt.Errorf("connect to broker: %w", err)
	}

	connect := &mqtt.Connect{
		ClientID:     c.clientID,
		CleanSession: true,
		KeepAlive:    60,
	}

	if err := mqtt.WritePacket(conn, connect); err != nil {
		conn.Close()
		return fmt.Errorf("send CONNECT: %w", err)
	}

	packet, err := mqtt.ReadPacket(conn)
	if err != nil {
		conn.Close()
		return fmt.Errorf("read CONNACK: %w", err)
	}

	connACK, ok := packet.(*mqtt.ConnACK)
	if !ok {
		conn.Close()
		return fmt.Errorf("expected CONNACK, received %T", packet)
	}

	if connACK.ReturnCode != uint8(mqtt.ConnectionAccepted) {
		conn.Close()
		return fmt.Errorf("broker rejected connection: %d", connACK.ReturnCode)
	}

	c.mu.Lock()
	defer c.mu.Unlock()

	if c.conn != nil {
		conn.Close()
		return fmt.Errorf("client already connected")
	}

	c.conn = conn
	return nil

}

func (c *Client) Subscribe(ctx context.Context, topic string) error {

	s := &mqtt.Subscription{
		Topic: topic,
		QoS:   0,
	}
	sub := &mqtt.Subscribe{
		PacketID:      15,
		Subscriptions: []mqtt.Subscription{*s},
	}

	if err := mqtt.WritePacket(c.conn, sub); err != nil {
		return fmt.Errorf("subscriber write: %w", err)
	}

	packet, err := mqtt.ReadPacket(c.conn)
	if err != nil {
		return fmt.Errorf("read subACK, received: %T", packet)
	}

	_, ok := packet.(*mqtt.SubACK)
	if !ok {
		c.conn.Close()
		return fmt.Errorf("expected SUBACK, received: %T", packet)
	}

	return nil

}

func (c *Client) Publish(ctx context.Context, topic string, payload []byte) error {
	c.mu.Lock()
	conn := c.conn
	c.mu.Unlock()

	if conn == nil {
		return fmt.Errorf("client is not connected")
	}

	packet := &mqtt.Publish{
		Topic:   topic,
		Payload: append([]byte(nil), payload...),
	}

	c.writeMu.Lock()
	defer c.writeMu.Unlock()

	if err := mqtt.WritePacket(conn, packet); err != nil {
		return fmt.Errorf("publish message: %w", err)
	}

	return nil
}

type Message struct {
	Topic   string
	Payload []byte
}

func (c *Client) Receive(ctx context.Context) (Message, error) {
	c.mu.Lock()
	conn := c.conn
	c.mu.Unlock()

	if conn == nil {
		return Message{}, fmt.Errorf("client is not connected")
	}

	if deadline, ok := ctx.Deadline(); ok {
		if err := conn.SetDeadline(deadline); err != nil {
			return Message{}, err
		}
		defer conn.SetDeadline(time.Time{})
	}

	packet, err := mqtt.ReadPacket(conn)
	if err != nil {
		return Message{}, fmt.Errorf("read packet: %w", err)
	}

	publish, ok := packet.(*mqtt.Publish)
	if !ok {
		return Message{}, fmt.Errorf("expected PUBLISH, received: %T", packet)
	}

	return Message{
		Topic:   publish.Topic,
		Payload: append([]byte(nil), publish.Payload...),
	}, nil

}
