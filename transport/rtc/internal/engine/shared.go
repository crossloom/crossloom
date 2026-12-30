package engine

import (
	"github.com/pion/interceptor"
)

const (
	// the shared outbound queue capacity
	DefaultSendQueueSize = 5000
	// the shared send-readiness high watermark
	DefaultSendQueueCapHard = 4000
)

func CloseSignal(ch chan struct{}) {
	if ch == nil {
		return
	}
	select {
	case <-ch:
	default:
		close(ch)
	}
}

func ApplyRefreshedCredentials(creds Credentials, url, token *string, extra map[string]*string) {
	if creds.URL != "" && url != nil {
		*url = creds.URL
	}
	if creds.Token != "" && token != nil {
		*token = creds.Token
	}
	for key, target := range extra {
		if value := creds.Extra[key]; value != "" && target != nil {
			*target = value
		}
	}
}

// the common read surface of pion RTP senders and receivers
type RTCPReader interface {
	Read(buf []byte) (n int, attributes interceptor.Attributes, err error)
}

// reads and discards RTCP until the pion endpoint closes
func DrainRTCP(reader RTCPReader) {
	buf := make([]byte, 1500)
	for {
		if _, _, err := reader.Read(buf); err != nil {
			return
		}
	}
}
