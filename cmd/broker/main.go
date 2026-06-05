package main

import (
	"fmt"
	"io"
	"log"
	"net"

	"github.com/JoseTheodoro/fig/internal"
)

type Server struct {
	router *internal.Router
}

func NewServer() *Server {
	return &Server{
		router: internal.NewRouter(),
	}
}

func (s *Server) Start() {
	ln, err := net.Listen("tcp", ":1883")
	if err != nil {
		log.Fatal("net listen error:", err)
	}
	fmt.Println("TCP Server started :1883")
	for {
		conn, err := ln.Accept()
		if err != nil {
			fmt.Println("accept connection error:", err)
			continue
		}
		fmt.Println("Ready for accept connections")

		go s.handleConnection(conn)
	}

}

func (s *Server) packetDecode(c net.Conn, activeClientID *string, b1 byte, remLen int, payload []byte) {

	msgType := b1 >> 4

	switch msgType {
	case 1: // CONNECT
		fmt.Printf("Received CONNECT | Payload length: %d bytes\n", remLen)
		packetConn := &internal.ConnectPacket{}
		err := packetConn.Decode(payload)
		if err != nil {
			fmt.Println("Error on Decode packet", err)
			return
		}
		*activeClientID = packetConn.ClientID
		r := []byte{0x20, 0x02, 0x00, 0x00}
		c.Write(r)
		client := &internal.Client{
			ID:   *activeClientID,
			Conn: c,
		}
		s.router.AddClient(client)
	case 3: // PUBLISH
		publishPacket := &internal.PublishPacket{}
		err := publishPacket.Decode(payload)
		if err != nil {
			fmt.Println("error on decode payload publish", err)
			return
		}
		fmt.Printf("Received PUBLISH | Payload Length: %d bytes\n", remLen)
		fmt.Printf(">> MESSEGE RECEIVED <<\n")
		fmt.Printf("Topic: %s\n", publishPacket.TopicName)
		fmt.Printf("Message: %s\n", string(publishPacket.Payload))
		fmt.Println("---------------------------------------")

		s.router.Broadcast(publishPacket)
	case 8: // SUBSCRIBE
		subscribePacket := &internal.SubscribePacket{}
		err := subscribePacket.Decode(payload)
		if err != nil {
			fmt.Println("error on decode SUBSCRIBE:", err)
		}

		fmt.Printf(">> SUBSCRIBE RECEIVED from client [%s] <<\n", *activeClientID)

		client, exist := s.router.GetClient(*activeClientID)
		if !exist {
			fmt.Printf("client not found")
			return
		}

		for _, topic := range subscribePacket.Topics {
			s.router.Subscribe(topic, client)
		}

		subpack := internal.BuildSubACK(subscribePacket.PacketID)
		c.Write(subpack)
		fmt.Printf("SUBACK sent PackedID: %d", subscribePacket.PacketID)
		fmt.Printf("-------------------------------------------------")

	default:
		fmt.Printf("Unknown Message: Type: %d\n", msgType)
	}

}

func DecodeRemainingLength(c net.Conn) (int, error) {
	multiplier := 1
	value := 0
	buf := make([]byte, 1)

	for {
		_, err := io.ReadFull(c, buf)
		if err != nil {
			return 0, err
		}

		encodedByte := int(buf[0])
		value += (encodedByte & 127) * multiplier

		if (encodedByte & 128) == 0 {
			break
		}

		multiplier *= 128
		if multiplier > 128*128*128 {
			return 0, fmt.Errorf("malformed packet")
		}
	}
	return value, nil
}

func (s *Server) handleConnection(c net.Conn) {
	defer c.Close()

	var activeClientID string

	for {
		headerBuf := make([]byte, 1)
		_, err := io.ReadFull(c, headerBuf)
		if err != nil {
			if err == io.EOF {
				if activeClientID != "" {
					s.router.RemoveClient(activeClientID)
				}
				return
			}
			log.Println("reading packet error:", err)
			return
		}

		remLen, err := DecodeRemainingLength(c)
		if err != nil {
			fmt.Println("error decoding remaining length:", err)
			return
		}

		var payloadBuf []byte
		if remLen > 0 {
			payloadBuf = make([]byte, remLen)
			_, err := io.ReadFull(c, payloadBuf)
			if err != nil {
				fmt.Println("error reading payload: ", err)
				return
			}
		}

		s.packetDecode(c, &activeClientID, headerBuf[0], remLen, payloadBuf)

	}
}

func main() {
	server := NewServer()
	server.Start()
}
