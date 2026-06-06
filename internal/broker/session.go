package broker

import (
	"context"
	"io"
	"net"
	"sync"

	"github.com/JoseTheodoro/fig/internal/mqtt"
)

type clientSession struct {
	clientID string
	conn     net.Conn
	writeMu  sync.Mutex
}

func (b *Broker) handleConnection(ctx context.Context, conn net.Conn) {
	defer conn.Close()

	session := &clientSession{
		conn: conn,
	}

	defer func() {
		if session.clientID != "" {
			b.router.removeClient(session)

			b.logger.Info("client_desconnected", "client_id", session.clientID)
		}
	}()

	for {
		packet, err := mqtt.ReadPacket(conn)
		if err != nil {
			if err != io.EOF {
				b.logger.Error("read packet", "error", err)
			}
			return
		}

		if err := b.handlePacket(ctx, session, packet); err != nil {
			b.logger.Error("handle packet", "error", err)
			return
		}
	}

}

func (s *clientSession) writePacket(packet mqtt.Packet) error {
	s.writeMu.Lock()
	defer s.writeMu.Unlock()

	return mqtt.WritePacket(s.conn, packet)
}
