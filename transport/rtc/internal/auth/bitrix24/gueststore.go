package bitrix24

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"maps"
	"os"
	"path/filepath"
	"strconv"
	"sync"
	"time"

	"github.com/crossloom/crossloom/transport/rtc/internal/logger"
)

const (
	guestFileVersion = 1
	maxGuestFile     = 64 << 10
	maxGuests        = 64
	maxGuestValue    = 512
	guestTouch       = 24 * time.Hour
	// how many links of one process may keep a guest of one room
	guestSlots = 16
)

type storedGuest struct {
	Value string `json:"value"`
	Used  int64  `json:"used"`
}

type guestFile struct {
	V      int                    `json:"v"`
	Guests map[string]storedGuest `json:"guests"`
}

// the guests in a file that several processes may share: each write reads it
// again first
type guestStore struct {
	path string
	mu   sync.Mutex
	said bool
}

func guestStoreKey(room string, slot int) string {
	sum := sha256.Sum256([]byte("bitrix24\n" + room + "\n" + strconv.Itoa(slot)))
	return hex.EncodeToString(sum[:])
}

// of the file in the config. a conference counts every guest that ever joined
// it
func (f *flight) store() *guestStore {
	f.p.mu.Lock()
	defer f.p.mu.Unlock()
	path := f.cfg.GuestFile
	s := f.p.stores[path]
	if s == nil {
		if f.p.stores == nil {
			f.p.stores = make(map[string]*guestStore)
		}
		s = &guestStore{path: path}
		f.p.stores[path] = s
	}
	return s
}

func (s *guestStore) read() map[string]storedGuest {
	file, err := os.Open(s.path)
	if err != nil {
		return map[string]storedGuest{}
	}
	defer func() { _ = file.Close() }()
	raw, err := io.ReadAll(io.LimitReader(file, maxGuestFile+1))
	var got guestFile
	if err != nil || len(raw) > maxGuestFile || json.Unmarshal(raw, &got) != nil ||
		got.V != guestFileVersion || got.Guests == nil {
		return map[string]storedGuest{}
	}
	return got.Guests
}

// applies edit to the file's guests and writes them back
func (s *guestStore) change(edit func(map[string]storedGuest)) {
	guests := s.read()
	before := maps.Clone(guests)
	edit(guests)
	for len(guests) > maxGuests {
		oldest := ""
		for key, g := range guests {
			if oldest == "" || g.Used < guests[oldest].Used {
				oldest = key
			}
		}
		delete(guests, oldest)
	}
	if maps.Equal(before, guests) {
		return
	}
	if err := s.write(guests); err != nil && !s.said {
		s.said = true
		logger.Warnf("bitrix24: the guest file cannot be written: %v", err)
	}
}

// puts the guests in place of the file at once; only the owner reads it
func (s *guestStore) write(guests map[string]storedGuest) error {
	raw, err := json.Marshal(guestFile{V: guestFileVersion, Guests: guests})
	if err != nil {
		return fmt.Errorf("encode: %w", err)
	}
	tmp, err := os.CreateTemp(filepath.Dir(s.path), ".guests-") // mode 0600
	if err != nil {
		return fmt.Errorf("create: %w", err)
	}
	_, err = tmp.Write(raw)
	if closed := tmp.Close(); err == nil {
		err = closed
	}
	if err == nil {
		err = os.Rename(tmp.Name(), s.path)
	}
	if err != nil {
		_ = os.Remove(tmp.Name())
		return fmt.Errorf("write: %w", err)
	}
	return nil
}

func (s *guestStore) get(key string, now time.Time) string {
	if s.path == "" || key == "" {
		return ""
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	kept := s.read()[key]
	if kept.Value != "" && now.Sub(time.Unix(kept.Used, 0)) >= guestTouch {
		s.change(func(all map[string]storedGuest) {
			if g, ok := all[key]; ok {
				g.Used = now.Unix()
				all[key] = g
			}
		})
	}
	return kept.Value
}

// keeps value under key; an empty one, or one too long, forgets the key
func (s *guestStore) put(key, value string, now time.Time) {
	if s.path == "" || key == "" {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.change(func(all map[string]storedGuest) {
		switch {
		case value == "" || len(value) > maxGuestValue:
			delete(all, key)
		case all[key].Value != value:
			all[key] = storedGuest{Value: value, Used: now.Unix()}
		}
	})
}
