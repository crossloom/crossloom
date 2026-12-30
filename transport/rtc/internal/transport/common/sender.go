package common

import (
	"errors"
	"hash/crc32"
	"sync"
	"sync/atomic"
	"time"
)

var ErrAckTimeout = errors.New("ack timeout")

// caps the per-attempt wait however large the payload is
const maxAckTimeout = 30 * time.Second

// describes how one transport paces and retries its fragments
type SenderConfig struct {
	// and Binding are stamped into every outgoing frame
	Role    byte
	Binding uint32
	// the maximum payload carried by one frame
	FragmentSize int
	// bounds how many times the still-unacked fragments of one message are
	// retransmitted before Send gives up
	MaxAttempts int
	// and BatchSize describe the writer's drain rate and are what makes the ack
	// budget cover a full round trip
	FrameInterval time.Duration
	BatchSize     int
	// the minimum per-attempt wait, used for payloads too small for the drain
	// estimate to matter
	AckFloor time.Duration
}

// owns the outbound half of an ack-based video transport
type Sender struct {
	cfg   SenderConfig
	queue *OutboundQueue
	acks  *AckTracker
	seq   atomic.Uint32
	mu    sync.Mutex
}

// binds a sender to the transport's outbound queue
func NewSender(cfg SenderConfig, queue *OutboundQueue) *Sender {
	return &Sender{cfg: cfg, queue: queue, acks: NewAckTracker()}
}

// fragments data, queues it and blocks until every fragment is acknowledged,
// the attempt budget is exhausted (ErrAckTimeout) or the transport closes
func (s *Sender) Send(data []byte) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	seq := s.seq.Add(1)
	crc := crc32.ChecksumIEEE(data)
	fragments := FragmentPayload(data, s.cfg.FragmentSize)

	waiter := s.acks.Register(seq, crc, len(fragments))
	defer s.acks.Unregister(seq)

	ackTimeout := PerAttemptAckTimeout(
		len(fragments), s.cfg.BatchSize, s.cfg.FrameInterval, s.cfg.AckFloor)

	// initial attempt sends every fragment; later attempts send whatever is
	// still unacked
	pending := make([]int, len(fragments))
	for i := range pending {
		pending[i] = i
	}

	for range s.cfg.MaxAttempts {
		if err := s.queueFragments(seq, crc, len(data), fragments, pending); err != nil {
			return err
		}

		done, err := s.await(waiter, ackTimeout)
		if err != nil {
			return err
		}
		if done {
			return nil
		}

		pending = waiter.Pending()
		if len(pending) == 0 {
			return nil
		}
	}

	return ErrAckTimeout
}

// the counter this sender draws message numbers from
func (s *Sender) Seq() *atomic.Uint32 { return &s.seq }

func (s *Sender) Resolve(seq, crc uint32, fragIdx uint16) {
	s.acks.Mark(seq, crc, int(fragIdx))
}

// queues the acknowledgement of one received fragment on the priority queue
func (s *Sender) Ack(seq, crc uint32, fragIdx uint16) {
	_ = s.queue.Enqueue(EncodeAck(s.cfg.Role, s.cfg.Binding, seq, crc, fragIdx), true)
}

// returns the presence beacon for this sender's role and binding
func (s *Sender) Hello() []byte {
	return EncodeHello(s.cfg.Role, s.cfg.Binding)
}

func (s *Sender) queueFragments(seq, crc uint32, totalLen int, fragments [][]byte, pending []int) error {
	for _, idx := range pending {
		frame := EncodeData(
			s.cfg.Role, s.cfg.Binding, seq, crc,
			totalLen, idx, len(fragments), fragments[idx])
		if err := s.queue.Enqueue(frame, false); err != nil {
			return err
		}
	}
	return nil
}

// blocks until every fragment is acked, the per-attempt timeout elapses, or the
// transport closes
func (s *Sender) await(waiter *AckWaiter, timeout time.Duration) (bool, error) {
	timer := time.NewTimer(timeout)
	defer timer.Stop()
	for {
		if waiter.Done() {
			return true, nil
		}
		select {
		case <-waiter.Notify():
			// re-check Done() at the top of the loop
		case <-timer.C:
			return waiter.Done(), nil
		case <-s.queue.closed:
			return false, s.queue.closedErr
		}
	}
}

// returns how long to wait for the acks of a fragments-sized message before
// retransmitting what is still missing
func PerAttemptAckTimeout(fragments, batchSize int, frameInterval, floor time.Duration) time.Duration {
	if batchSize <= 0 {
		batchSize = 1
	}
	drainTicks := (fragments + batchSize - 1) / batchSize
	estimated := time.Duration(drainTicks) * frameInterval * 3
	if estimated < floor {
		return floor
	}
	if estimated > maxAckTimeout {
		return maxAckTimeout
	}
	return estimated
}

// pushes an inbound data fragment into r and acknowledges it
func DeliverFragment(r *Reassembler, frame Frame, onData func([]byte), ack func(seq, crc uint32, fragIdx uint16)) {
	result, data := r.Push(Fragment{
		Seq:       frame.Seq,
		CRC:       frame.CRC,
		TotalLen:  frame.TotalLen,
		FragIdx:   frame.FragIdx,
		FragTotal: frame.FragTotal,
		FragCRC:   frame.FragCRC,
		Payload:   frame.Payload,
	})

	switch result {
	case ResultDelivered:
		if onData != nil {
			onData(data)
		}
		ack(frame.Seq, frame.CRC, frame.FragIdx)
	case ResultPartial, ResultDuplicate:
		ack(frame.Seq, frame.CRC, frame.FragIdx)
	case ResultIgnore:
		// malformed, out of range or corrupted; acknowledging it here is
		// exactly what would lose the message
	}
}
