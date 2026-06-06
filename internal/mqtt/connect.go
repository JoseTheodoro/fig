package mqtt

import (
	"encoding/binary"
	"fmt"
)

type Connect struct {
	ClientID     string
	CleanSession bool
	KeepAlive    uint16
	Username     string
	Password     string
}

func (p *Connect) packetType() PacketType {
	return PacketConnect
}

func (p *Connect) flags() byte {
	return 0x00
}

func (p *Connect) encodePayload() ([]byte, error) {
	if p.ClientID == "" {
		return nil, fmt.Errorf("client ID is required")
	}

	payload, err := appendString(nil, "MQTT")
	if err != nil {
		return nil, err
	}

	payload = append(payload, 0x04)
	var connectFlags byte

	if p.CleanSession {
		connectFlags |= 0x02
	}
	if p.Username != "" {
		connectFlags |= 0x80
	}
	if p.Password != "" {
		connectFlags |= 0x40
	}

	payload = append(payload, connectFlags)

	keepAlive := make([]byte, 2)
	binary.BigEndian.PutUint16(keepAlive, p.KeepAlive)
	payload = append(payload, keepAlive...)

	payload, err = appendString(payload, p.ClientID)
	if err != nil {
		return nil, err
	}

	if p.Username != "" {
		payload, err = appendString(payload, p.Username)
		if err != nil {
			return nil, err
		}
	}

	if p.Password != "" {
		payload, err = appendString(payload, p.Password)
		if err != nil {
			return nil, err
		}
	}

	return payload, nil

}

func decodeConnect(flags byte, payload []byte) (Packet, error) {

	if flags != 0 {
		return nil, fmt.Errorf("invlaid CONNECT fixed header flags: %04b", flags)
	}

	cursor := 0

	protocolName, err := readString(payload, &cursor)
	if err != nil {
		return nil, fmt.Errorf("read protocol name: %w", err)
	}

	if protocolName != "MQTT" {
		return nil, fmt.Errorf("invalid protocol name: %q", protocolName)
	}

	if len(payload)-cursor < 4 {
		return nil, fmt.Errorf("incomplete CONNECT variable header")
	}

	protocolLevel := payload[cursor]
	cursor++

	if protocolLevel != 4 {
		return nil, fmt.Errorf("unsupported protocol level: %d", protocolLevel)
	}

	connectFlags := payload[cursor]
	cursor++

	const (
		flagUsername     byte = 1 << 7
		flagPassword     byte = 1 << 6
		flagWillRetain   byte = 1 << 5
		flagWillQoS      byte = 3 << 3
		flagWill         byte = 1 << 2
		flagCleanSession byte = 1 << 1
		flagReserved     byte = 1
	)
	if connectFlags&flagReserved != 0 {
		return nil, fmt.Errorf("reserved CONNECT flag must be zero")
	}

	if connectFlags&flagPassword != 0 &&
		connectFlags&flagUsername == 0 {
		return nil, fmt.Errorf("password flag requires username flag")
	}

	hasWill := connectFlags&flagWill != 0
	hasWillOptions := connectFlags&(flagWillQoS|flagWillRetain) != 0

	if !hasWill && hasWillOptions {
		return nil, fmt.Errorf(
			"will QoS and retain flags require will flag",
		)
	}

	// Enquanto Will Message não estiver implementado.
	if hasWill {
		return nil, fmt.Errorf("will messages are not supported")
	}

	keepAlive := binary.BigEndian.Uint16(payload[cursor : cursor+2])
	cursor += 2

	clientID, err := readString(payload, &cursor)
	if err != nil {
		return nil, fmt.Errorf("read client ID: %w", err)
	}

	if clientID == "" {
		return nil, fmt.Errorf("client ID is required")
	}

	var username string

	if connectFlags&flagUsername != 0 {
		username, err = readString(payload, &cursor)
		if err != nil {
			return nil, fmt.Errorf("read username: %w", err)
		}
	}

	var password string

	if connectFlags&flagPassword != 0 {
		password, err = readString(payload, &cursor)
		if err != nil {
			return nil, fmt.Errorf("read password: %w", err)
		}
	}

	if cursor != len(payload) {
		return nil, fmt.Errorf(
			"unexpected CONNECT payload bytes: %d",
			len(payload)-cursor,
		)
	}

	return &Connect{
		ClientID:     clientID,
		CleanSession: connectFlags&flagCleanSession != 0,
		KeepAlive:    keepAlive,
		Username:     username,
		Password:     password,
	}, nil

}
