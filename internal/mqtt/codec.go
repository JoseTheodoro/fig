package mqtt

import (
	"fmt"
	"io"
)

func ReadPacket(reader io.Reader) (Packet, error) {

	var header [1]byte
	if _, err := io.ReadFull(reader, header[:]); err != nil {
		return nil, err
	}

	packetType := PacketType(header[0] >> 4)
	flags := header[0] & 0x0F

	remainingLength, err := readRemainingLength(reader)
	if err != nil {
		return nil, err
	}

	payload := make([]byte, remainingLength)

	if _, err := io.ReadFull(reader, payload); err != nil {
		return nil, fmt.Errorf("read payload: %w", err)
	}
	return decodePacket(packetType, flags, payload)
}

func WritePacket(writer io.Writer, packet Packet) error {

	if packet == nil {
		return fmt.Errorf("packet cannot be nil")
	}

	payload, err := packet.encodePayload()
	if err != nil {
		return fmt.Errorf("encode packet: %w", err)
	}

	header := byte(packet.packetType()<<4) | packet.flags()

	frame := []byte{header}
	frame = append(frame, encodeRemainingLength(len(payload))...)
	frame = append(frame, payload...)

	if err := writeAll(writer, frame); err != nil {
		return fmt.Errorf("wirte packet: %w", err)
	}
	return nil
}

func decodePacket(packetType PacketType, flags byte, payload []byte) (Packet, error) {

	switch packetType {
	case PacketConnect:
		return decodeConnect(flags, payload)
	case PacketConnACK:
		return decodeConnACK(flags, payload)
	case PacketPublish:
		return decodePublish(flags, payload)
	case PacketSubscribe:
		return decodeSubscribe(flags, payload)
	case PacketSubACK:
		return decodeSubACK(flags, payload)
	default:
		return nil, fmt.Errorf("unsupported packet type %d", packetType)
	}
}

func writeAll(writer io.Writer, data []byte) error {
	for len(data) > 0 {
		written, err := writer.Write(data)
		if err != nil {
			return err
		}

		if written == 0 {
			return io.ErrShortWrite
		}
		data = data[written:]
	}

	return nil
}
