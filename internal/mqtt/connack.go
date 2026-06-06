package mqtt

import "fmt"

type ConnACKReturnCode byte

const (
	ConnectionAccepted  ConnACKReturnCode = 0x00
	UnacceptableVersion ConnACKReturnCode = 0x01
	IdentifierRejected  ConnACKReturnCode = 0x02
	ServerUnavailable   ConnACKReturnCode = 0x03
	BadCredentials      ConnACKReturnCode = 0x04
	NotAuthorized       ConnACKReturnCode = 0x05
)

type ConnACK struct {
	SessionPresent bool
	ReturnCode     uint8
}

func (p *ConnACK) packetType() PacketType {
	return PacketConnACK
}

func (p *ConnACK) flags() byte {
	return 0x00
}

func (p *ConnACK) encodePayload() ([]byte, error) {
	if p.ReturnCode > uint8(NotAuthorized) {
		return nil, fmt.Errorf("invalid CONNACK return code: %d", p.ReturnCode)
	}

	if p.SessionPresent && p.ReturnCode != uint8(ConnectionAccepted) {
		return nil, fmt.Errorf("session present requires accepted connection")
	}

	var acknowledgeFlags byte
	if p.SessionPresent {
		acknowledgeFlags = 0x01
	}

	return []byte{
		acknowledgeFlags,
		byte(p.ReturnCode),
	}, nil

}

func decodeConnACK(flags byte, payload []byte) (Packet, error) {
	if flags != 0 {
		return nil, fmt.Errorf("invalid CONNACK flags: %04b", flags)
	}

	if len(payload) != 2 {
		return nil, fmt.Errorf(
			"invalid CONNACK payload length: %d",
			len(payload),
		)
	}

	acknowledgeFlags := payload[0]
	returnCode := ConnACKReturnCode(payload[1])

	if acknowledgeFlags&0xFE != 0 {
		return nil, fmt.Errorf("invalid CONNACK acknowledge flags")
	}

	if returnCode > NotAuthorized {
		return nil, fmt.Errorf(
			"invalid CONNACK return code: %d",
			returnCode,
		)
	}

	sessionPresent := acknowledgeFlags&0x01 != 0

	if sessionPresent && returnCode != ConnectionAccepted {
		return nil, fmt.Errorf(
			"session present requires accepted connection",
		)
	}

	return &ConnACK{
		SessionPresent: sessionPresent,
		ReturnCode:     uint8(returnCode),
	}, nil
}
