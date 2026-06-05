package main

import (
	"fmt"
	"io"
	"math/rand/v2"
	"net"
	"time"

	"github.com/JoseTheodoro/fig/internal"
)

func main() {

	fmt.Println("publishing message....")
	conn, err := net.Dial("tcp", ":1883")
	if err != nil {
		fmt.Println(err)
	}
	defer conn.Close()

	clientID := fmt.Sprintf("client_publisher_%d", rand.Int32())
	connPacket := internal.NewConnectPacket(clientID)
	conn.Write(connPacket.Encode())

	connACK := make([]byte, 4)
	io.ReadFull(conn, connACK)

	topic := "orders/approved"
	jsonPayload := []byte(`{"order_id": "ORD-9988"}`)

	for i := 1; i <= 10000; i++ {
		time.Sleep(100 * time.Millisecond)
		pubPacket := internal.NewPublishPacket(topic, jsonPayload)
		conn.Write(pubPacket.Encode())

		fmt.Printf("Message published on topic: %s\n", topic)
		fmt.Printf("Message Body: %s\n", string(jsonPayload))

	}

}
