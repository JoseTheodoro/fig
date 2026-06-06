package mqtt

import (
	"encoding/binary"
	"fmt"
)

type SubACK struct {
	PacketID    uint16
	ReturnCodes []byte
}

func (p *SubACK) packetType() PacketType {
	return PacketSubACK
}

func (p *SubACK) encodePayload() ([]byte, error) {
	if p.PacketID == 0 {
		return nil, fmt.Errorf("SUBACK packet ID cannot be zero")
	}

	if len(p.ReturnCodes) == 0 {
		return nil, fmt.Errorf("SUBACK requires at least one return code")
	}

	payload := make([]byte, 2, 2+len(p.ReturnCodes))
	binary.BigEndian.PutUint16(payload, p.PacketID)

	for _, code := range p.ReturnCodes {
		if code != 0x00 && code != 0x80 {
			return nil, fmt.Errorf("unsupported SUBACK return code: %#x", code)
		}
		payload = append(payload, code)
	}
	return payload, nil
}

func (p *SubACK) flags() byte {
	return 0x00
}

func decodeSubACK(flags byte, payload []byte) (Packet, error) {
	if flags != 0 {
		return nil, fmt.Errorf("invalid SUBACK flags: %04b", flags)
	}

	if len(payload) < 3 {
		return nil, fmt.Errorf("invalid SUBACK payload length: %d", len(payload))
	}

	packetID := binary.BigEndian.Uint16(payload[:2])
	if packetID == 0 {
		return nil, fmt.Errorf("SUBACK packet ID cannot be zero")
	}

	returnCodes := append([]byte(nil), payload[2:]...)

	for _, code := range returnCodes {
		if code != 0x00 && code != 0x80 {
			return nil, fmt.Errorf(
				"unsupported SUBACK return code: %#x",
				code,
			)
		}
	}

	return &SubACK{
		PacketID:    packetID,
		ReturnCodes: returnCodes,
	}, nil
}
