package mqtt

import "fmt"

type Publish struct {
	Topic   string
	Payload []byte
}

func (p *Publish) packetType() PacketType {
	return PacketPublish
}

func (p *Publish) flags() byte {
	return 0
}

func (p *Publish) encodePayload() ([]byte, error) {
	if p.Topic == "" {
		return nil, fmt.Errorf("publish topic is required")
	}

	payload, err := appendString(nil, p.Topic)
	if err != nil {
		return nil, err
	}

	payload = append(payload, p.Payload...)

	return payload, nil

}

func decodePublish(flags byte, payload []byte) (Packet, error) {
	if flags != 0 {
		return nil, fmt.Errorf("unsupported PUBLISH flags: %04b", flags)
	}

	cursor := 0
	topic, err := readString(payload, &cursor)
	if err != nil {
		return nil, fmt.Errorf("read publish topic: %w", err)
	}
	if topic == "" {
		return nil, fmt.Errorf("publish topic is required")
	}
	message := append([]byte(nil), payload[cursor:]...)

	return &Publish{
		Topic:   topic,
		Payload: message,
	}, nil

}
