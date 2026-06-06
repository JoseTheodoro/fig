package mqtt

import (
	"encoding/binary"
	"fmt"
)

type Subscription struct {
	Topic string
	QoS   byte
}

type Subscribe struct {
	PacketID      uint16
	Subscriptions []Subscription
}

func (p *Subscribe) packetType() PacketType {
	return PacketSubscribe
}

func (p *Subscribe) flags() byte {
	return 0x02
}

func (p *Subscribe) encodePayload() ([]byte, error) {
	if p.PacketID == 0 {
		return nil, fmt.Errorf("packet ID cannot by zero")
	}

	payload := make([]byte, 2)
	binary.BigEndian.PutUint16(payload, p.PacketID)

	for _, subscription := range p.Subscriptions {
		if subscription.QoS != 0 {
			return nil, fmt.Errorf("only QoS 0 is supported")
		}

		var err error
		payload, err = appendString(payload, subscription.Topic)
		if err != nil {
			return nil, err
		}
		payload = append(payload, subscription.QoS)
	}

	return payload, nil

}

func decodeSubscribe(flags byte, payload []byte) (Packet, error) {
	if flags != 0x02 {
		return nil, fmt.Errorf("invalid SUBSCRIBE flags")
	}
	if len(payload) < 2 {
		return nil, fmt.Errorf("missing packet ID")
	}

	packet := &Subscribe{
		PacketID: binary.BigEndian.Uint16(payload[:2]),
	}

	cursor := 2

	for cursor < len(payload) {
		topic, err := readString(payload, &cursor)
		if err != nil {
			return nil, err
		}
		if cursor >= len(payload) {
			return nil, fmt.Errorf("missing subscription QoS")
		}

		qos := payload[cursor]
		cursor++

		if qos != 0 {
			return nil, fmt.Errorf("only QoS 0 is supported")
		}

		packet.Subscriptions = append(packet.Subscriptions, Subscription{
			Topic: topic,
			QoS:   qos,
		})
	}

	return packet, nil

}
