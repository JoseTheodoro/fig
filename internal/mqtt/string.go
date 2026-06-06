package mqtt

import (
	"encoding/binary"
	"fmt"
)

func appendString(destination []byte, value string) ([]byte, error) {

	if len(value) > 0xFFFF {
		return nil, fmt.Errorf("string exceeds MQTT limit")
	}

	size := make([]byte, 2)
	binary.BigEndian.PutUint16(size, uint16(len(value)))

	destination = append(destination, size...)
	destination = append(destination, value...)

	return destination, nil

}

func readString(payload []byte, cursor *int) (string, error) {
	if len(payload)-*cursor < 2 {
		return "", fmt.Errorf("missing string length")
	}

	length := int(binary.BigEndian.Uint16(payload[*cursor : *cursor+2]))
	*cursor += 2

	if len(payload)-*cursor < length {
		return "", fmt.Errorf("incomplete string")
	}

	value := string(payload[*cursor : *cursor+length])
	*cursor += length

	return value, nil

}
