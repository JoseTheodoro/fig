package mqtt

import (
	"fmt"
	"io"
)

const maxRemainingLength = 268435455

func encodeRemainingLength(length int) []byte {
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

func readRemainingLength(reader io.Reader) (int, error) {

	value := 0
	multiplier := 1

	for count := 0; count < 4; count++ {
		var current [1]byte

		if _, err := io.ReadFull(reader, current[:]); err != nil {
			return 0, err
		}

		value += int(current[0]&0x7F) * multiplier

		if current[0]&0x80 == 0 {
			if value > maxRemainingLength {
				return 0, fmt.Errorf("remaining length exceeds maximum")
			}
			return value, nil
		}

		multiplier *= 0x80

	}

	return 0, fmt.Errorf("malformed remaining length")

}
