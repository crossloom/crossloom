package common

// queue sizes for the outbound frame pair
const (
	outboundDataQueueSize = 256
	outboundAckQueueSize  = 64
)

// the two-channel send queue shared by the ack-based video transports
type OutboundQueue struct {
	data   chan []byte
	acks   chan []byte
	closed <-chan struct{}
	// returned by Enqueue once the transport is shutting down
	closedErr error
}

// creates the queue pair. done is the transport's close channel and closedErr
// is the sentinel Enqueue returns after it fires
func NewOutboundQueue(done <-chan struct{}, closedErr error) *OutboundQueue {
	return &OutboundQueue{
		data:      make(chan []byte, outboundDataQueueSize),
		acks:      make(chan []byte, outboundAckQueueSize),
		closed:    done,
		closedErr: closedErr,
	}
}

func (q *OutboundQueue) Next() ([]byte, bool) {
	select {
	case <-q.closed:
		return nil, false
	case frame := <-q.acks:
		return frame, true
	default:
	}

	select {
	case <-q.closed:
		return nil, false
	case frame := <-q.acks:
		return frame, true
	case frame := <-q.data:
		return frame, true
	default:
		return nil, true
	}
}

// queues frame, on the priority ack channel when priority is set
func (q *OutboundQueue) Enqueue(frame []byte, priority bool) error {
	// check the close signal first: once closed, Enqueue must fail even though
	// the channel below may still have room
	select {
	case <-q.closed:
		return q.closedErr
	default:
	}

	ch := q.data
	if priority {
		ch = q.acks
	}

	select {
	case <-q.closed:
		return q.closedErr
	case ch <- frame:
		return nil
	}
}

func (q *OutboundQueue) Len() int { return len(q.data) }
