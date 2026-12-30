package engine

import (
	"time"

	"github.com/pion/interceptor/pkg/nack"
	"github.com/pion/webrtc/v4"
)

const (

	// how often this side asks the relay for the packets that are missing.
	// pion's default of 100 ms is a repair 50 ms late before the round trip has
	// begun
	nackInterval = 30 * time.Millisecond
	// how many times one packet is asked for. pion asks every interval whether
	// or not an answer can be back yet
	nackTries = 5
	// how many packets late a packet may come. pion's default is 64
	srtpReplayWindow = 1024
)

func DefaultInterceptorOptions() []webrtc.InterceptorOption {
	return []webrtc.InterceptorOption{webrtc.WithNackGeneratorOptions(
		nack.GeneratorInterval(nackInterval), nack.GeneratorMaxNacksPerPacket(nackTries),
	)}
}
