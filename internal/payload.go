package internal

import (
	"encoding/binary"
	"fmt"
)

const (
	CONNECT = 1
)

type ConnectPacket struct {
	ProtocolName  string
	ProtocolLevel uint8
	CleanSession  bool
	KeepAlive     uint16

	HasUsername bool
	HasPassword bool

	ClientID string
	Username string
	Password string
}

func NewConnectPacket(clientID string) *ConnectPacket {
	return &ConnectPacket{
		ProtocolName:  "MQTT",
		ProtocolLevel: 4,
		CleanSession:  true,
		KeepAlive:     60,
		HasUsername:   false,
		HasPassword:   false,
		ClientID:      clientID,
	}
}

func (p *ConnectPacket) Encode() []byte {

	var varHeader []byte

	varHeader = append(varHeader, encodeString(p.ProtocolName)...)
	varHeader = append(varHeader, p.ProtocolLevel)

	var flags byte
	if p.CleanSession {
		flags |= (1 << 1)
	}
	if p.HasPassword {
		flags |= (1 << 6)
	}
	if p.HasUsername {
		flags |= (1 << 7)
	}

	varHeader = append(varHeader, flags)

	keepAliveBytes := make([]byte, 2)
	binary.BigEndian.PutUint16(keepAliveBytes, p.KeepAlive)
	varHeader = append(varHeader, keepAliveBytes...)

	// payload
	var payload []byte
	payload = append(payload, encodeString(p.ClientID)...)

	if p.HasUsername {
		payload = append(payload, encodeString(p.Username)...)
	}
	if p.HasPassword {
		payload = append(payload, encodeString(p.Password)...)
	}

	// calculo do reamining length
	lenTotal := len(varHeader) + len(payload)
	bytesLen := encodeRemainLength(lenTotal)

	// packet final
	var finalPacket []byte
	fixedHeaderByte := byte(CONNECT << 4)
	finalPacket = append(finalPacket, fixedHeaderByte)
	finalPacket = append(finalPacket, bytesLen...)

	finalPacket = append(finalPacket, varHeader...)
	finalPacket = append(finalPacket, payload...)

	return finalPacket

}

func (p *ConnectPacket) Decode(payload []byte) error {
	cursor := 0

	cursor += 7
	cursor += 3

	if len(payload) < cursor+2 {
		return fmt.Errorf("payload malformed")
	}
	clientLen := int(binary.BigEndian.Uint16(payload[cursor : cursor+2]))
	cursor += 2

	if len(payload) < cursor+clientLen {
		return fmt.Errorf("client id malformed")
	}
	p.ClientID = string(payload[cursor : cursor+clientLen])

	return nil
}

func encodeString(s string) []byte {
	bytesString := []byte(s)
	lenByte := uint16(len(bytesString))

	encoded := make([]byte, 2+len(bytesString))

	binary.BigEndian.PutUint16(encoded[0:2], lenByte)
	copy(encoded[2:], bytesString)

	return encoded
}

func encodeRemainLength(length int) []byte {
	var encodedBytes []byte
	for {
		encodedByte := byte(length % 128)

		length = length / 128

		if length > 0 {
			encodedByte = encodedByte | 128
		}
		encodedBytes = append(encodedBytes, encodedByte)

		if length == 0 {
			break
		}
	}
	return encodedBytes
}

type PublishPacket struct {
	TopicName string
	Payload   []byte
}

func NewPublishPacket(topic string, payload []byte) *PublishPacket {
	return &PublishPacket{
		TopicName: topic,
		Payload:   payload,
	}
}

func (p *PublishPacket) Encode() []byte {
	var varHeader []byte
	varHeader = append(varHeader, encodeString(p.TopicName)...)

	lenTotal := len(varHeader) + len(p.Payload)
	bytesLen := encodeRemainLength(lenTotal)

	var finalPacket []byte

	finalPacket = append(finalPacket, byte(3<<4))
	finalPacket = append(finalPacket, bytesLen...)
	finalPacket = append(finalPacket, varHeader...)
	finalPacket = append(finalPacket, p.Payload...)

	return finalPacket
}

func (p *PublishPacket) Decode(payload []byte) error {
	if len(payload) < 2 {
		return fmt.Errorf("payload curto")
	}

	topicLen := int(binary.BigEndian.Uint16(payload[0:2]))
	cursor := 2

	if len(payload) < cursor+topicLen {
		return fmt.Errorf("payload inconpleto")
	}

	p.TopicName = string(payload[cursor : cursor+topicLen])
	cursor += topicLen
	p.Payload = make([]byte, len(payload)-cursor)
	copy(p.Payload, payload[cursor:])

	return nil
}

type SubscribePacket struct {
	PacketID uint16
	Topics   []string
}

func (p *SubscribePacket) Decode(payload []byte) error {
	if len(payload) < 2 {
		return fmt.Errorf("payload curto packetid 2 bytes")
	}

	p.PacketID = binary.BigEndian.Uint16(payload[0:2])
	cursor := 2

	for cursor < len(payload) {
		if len(payload) < cursor+2 {
			return fmt.Errorf("error reading topic length")
		}

		topicLen := int(binary.BigEndian.Uint16(payload[cursor : cursor+2]))
		cursor += 2

		if len(payload) < cursor+topicLen {
			return fmt.Errorf("topic does not exists")
		}

		topic := string(payload[cursor : cursor+topicLen])
		cursor += topicLen

		if len(payload) < cursor+1 {
			return fmt.Errorf("error reading QoS")
		}

		cursor += 1

		p.Topics = append(p.Topics, topic)

	}

	return nil
}

func (p *SubscribePacket) Encode() []byte {
	var payload []byte

	idBytes := make([]byte, 2)
	binary.BigEndian.PutUint16(idBytes, p.PacketID)
	payload = append(payload, idBytes...)

	for _, topic := range p.Topics {
		payload = append(payload, encodeString(topic)...)
		payload = append(payload, 0x00)
	}

	bytesLen := encodeRemainLength(len(payload))
	var finalPacket []byte

	fixedHeaderByte := byte((8 << 4) | 2)
	finalPacket = append(finalPacket, fixedHeaderByte)
	finalPacket = append(finalPacket, bytesLen...)
	finalPacket = append(finalPacket, payload...)

	return finalPacket

}

func BuildSubACK(packetID uint16) []byte {
	// Byte 1: Tipo 9 (SUBACK)
	// Byte 2 Remaining Length = 3 (packetID+tipo 9)
	// Byte 3-4 PacketID puro
	// Byte 5 0: Sucesso

	pack := make([]byte, 5)
	pack[0] = (9 << 4)
	pack[1] = 0x03
	binary.BigEndian.PutUint16(pack[2:4], packetID)
	pack[4] = 0x00

	return pack

}
