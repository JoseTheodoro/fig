package broker

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"sync"

	"github.com/JoseTheodoro/fig/internal/mqtt"
)

type Broker struct {
	address string
	logger  *slog.Logger
	router  *router

	mu       sync.Mutex
	listener net.Listener
}

func New(options ...Option) *Broker {
	b := &Broker{
		address: ":1883",
		logger:  slog.Default(),
		router:  newRouter(),
	}

	for _, option := range options {
		option(b)
	}
	return b
}

func (b *Broker) serve(ctx context.Context, listener net.Listener) error {
	b.mu.Lock()
	b.listener = listener
	b.mu.Unlock()

	go func() {
		<-ctx.Done()
		_ = listener.Close()
	}()

	b.logger.Info("broker started", "address", listener.Addr())

	for {
		conn, err := listener.Accept()
		if err != nil {
			if ctx.Err() != nil || errors.Is(err, net.ErrClosed) {
				return nil
			}
			b.logger.Error("accept connection", "error", err)
			continue
		}

		go b.handleConnection(ctx, conn)
	}
}

func (b *Broker) ListenAndServe(ctx context.Context) error {
	listener, err := net.Listen("tcp", b.address)
	if err != nil {
		return err
	}

	return b.serve(ctx, listener)
}

func (b *Broker) handlePacket(ctx context.Context, session *clientSession, packet mqtt.Packet) error {

	switch packet := packet.(type) {
	case *mqtt.Connect:
		if session.clientID != "" {
			return fmt.Errorf("CONNECT already received")
		}

		b.logger.Info("clinet connected", "client_id", packet.ClientID, "keep_alive", packet.KeepAlive)

		session.clientID = packet.ClientID
		b.router.addClient(packet.ClientID, session)

		return session.writePacket(&mqtt.ConnACK{
			SessionPresent: false,
			ReturnCode:     uint8(mqtt.ConnectionAccepted),
		})

	case *mqtt.Subscribe:
		if session.clientID == "" {
			return fmt.Errorf("client must CONNECT before SUBSCRIBE")
		}

		returnCodes := make([]byte, len(packet.Subscriptions))

		for i, subscription := range packet.Subscriptions {
			b.router.subscribe(subscription.Topic, session)
			returnCodes[i] = 0x00
		}

		return session.writePacket(&mqtt.SubACK{
			PacketID: packet.PacketID,
			ReturnCodes: []byte{
				0x00,
			},
		})
	case *mqtt.Publish:
		if session.clientID == "" {
			return fmt.Errorf("client must CONNECT before PUBLISH")
		}
		return b.router.publish(packet)
	default:
		return fmt.Errorf("unsupported packet type: %T", packet)

	}

}

func (b *Broker) Shutdown(ctx context.Context) error {
	return nil
}
