package mqtt

type PacketType byte

const (
	PacketConnect    PacketType = 1
	PacketConnACK    PacketType = 2
	PacketPublish    PacketType = 3
	PacketSubscribe  PacketType = 8
	PacketSubACK     PacketType = 9
	PacketDisconnect PacketType = 14
)

type Packet interface {
	packetType() PacketType
	flags() byte
	encodePayload() ([]byte, error)
}
