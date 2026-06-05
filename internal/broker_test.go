package internal

import (
	"fmt"
	"io"
	"log"
	"math/rand/v2"
	"net"
	"testing"
)

func TestClient(t *testing.T) {
	clientID := fmt.Sprintf("CLIENT_%d", rand.Int32())
	packet := NewConnectPacket(clientID)
	packet.HasPassword = true
	packet.Password = "123456"
	packet.HasUsername = true
	packet.Username = "theodoro"

	bytes := packet.Encode()

	t.Logf("Packet Length: %d bytes", len(bytes))
	t.Logf("Hex: %#X", bytes)

	conn, err := net.Dial("tcp", ":1883")
	if err != nil {
		log.Fatal(err)
	}

	n, err := conn.Write(bytes)
	if err != nil {
		log.Fatal("send packet error:", err)
	}

	t.Logf("written %d bytes on broker\n", n)

	response := make([]byte, 4)
	_, err = io.ReadFull(conn, response)
	if err != nil {
		t.Fatal("error on reading responde from broker", err)
	}
	t.Logf("Response from Broker: (hex) %#X", response)

	if response[0] == 0x20 && response[3] == 0x00 {
		t.Log("Handshake!!! Connected!")
	} else {
		t.Errorf("Connection refused. Packet: %#X", response)
	}

	jsonMessage := []byte(`{"name": "Theodoro", "operacao": "debito", "valor": 50000}`)

	publish := NewPublishPacket("/ledger/transacoes/processar", jsonMessage)
	msg := publish.Encode()
	n, err = conn.Write(msg)
	if err != nil {
		t.Fatal(err)
	}

	t.Logf("published %d bytes on broker", n)

	select {}

}
