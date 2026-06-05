package main

import (
	"fmt"
	"io"
	"math/rand/v2"
	"net"

	"github.com/JoseTheodoro/fig/internal"
)

const (
	PUBLISH = 3
)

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

func main() {

	fmt.Println("starting subscribe...")

	conn, err := net.Dial("tcp", ":1883")
	if err != nil {
		fmt.Println(err)
	}
	defer conn.Close()

	clientID := fmt.Sprintf("client_subscriber_%d", rand.Int32())
	connPacket := internal.NewConnectPacket(clientID)
	conn.Write(connPacket.Encode())

	connACK := make([]byte, 4)
	io.ReadFull(conn, connACK)

	subPacket := &internal.SubscribePacket{
		PacketID: 15,
		Topics:   []string{"orders/approved"},
	}

	conn.Write(subPacket.Encode())
	subACK := make([]byte, 5)
	io.ReadFull(conn, subACK)
	fmt.Printf("ClientID: %s listen topic %s", clientID, subPacket.Topics[0])

	fmt.Println("waiting for messages....\n-------------------------")
	for {
		headerBuf := make([]byte, 1)
		_, err := io.ReadFull(conn, headerBuf)
		if err != nil {
			if err == io.EOF {
				fmt.Println("Broker closed connection")
				return
			}
			fmt.Println("Error reading network:", err)
			return
		}

		remLen, err := DecodeRemainingLength(conn)
		if err != nil {
			fmt.Println("error decode remaining lenght:", err)
			return
		}

		payloadBuf := make([]byte, remLen)
		if remLen > 0 {
			io.ReadFull(conn, payloadBuf)
		}

		if headerBuf[0]>>4 == PUBLISH {
			pubPacket := &internal.PublishPacket{}
			err := pubPacket.Decode(payloadBuf)
			if err != nil {
				fmt.Println("error reading publish:", err)
				continue
			}

			fmt.Printf("<< Message received << \n")
			fmt.Printf("Topic: %s\n", pubPacket.TopicName)
			fmt.Printf("Message: %s\n", string(pubPacket.Payload))

		}

	}

}
