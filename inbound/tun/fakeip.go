package tun

import (
	"container/list"
	"encoding/binary"
	"math/big"
	"net/netip"
	"strings"
	"sync"
)

// pool hands out fake addresses for domains. Offset i maps to the i-th
// address of each pool, so a domain has the same offset in IPv4 and IPv6.
// When every offset is taken, the least recently used domain without open
// connections gives its offset up.
type pool struct {
	v4, v6 netip.Prefix
	size   uint64 // usable offsets, starting at 1

	mu       sync.Mutex
	next     uint64
	byDomain map[string]*entry
	byOffset map[uint64]*entry
	lru      *list.List // front is most recent
}

type entry struct {
	domain string
	offset uint64
	refs   int
	elem   *list.Element
}

func newPool(v4, v6 netip.Prefix) *pool {
	size := uint64(1<<63 - 1)
	for _, p := range []netip.Prefix{v4, v6} {
		if !p.IsValid() {
			continue
		}
		host := p.Addr().BitLen() - p.Bits()
		// Skip the network address and, for IPv4, broadcast.
		if host < 63 {
			size = min(size, uint64(1)<<host-2)
		}
	}
	return &pool{
		v4: v4.Masked(), v6: v6.Masked(), size: size, next: 1,
		byDomain: map[string]*entry{}, byOffset: map[uint64]*entry{}, lru: list.New(),
	}
}

func addrAt(p netip.Prefix, off uint64) netip.Addr {
	if !p.IsValid() {
		return netip.Addr{}
	}
	b := new(big.Int).SetBytes(p.Addr().AsSlice())
	b.Add(b, new(big.Int).SetUint64(off))
	out := make([]byte, p.Addr().BitLen()/8)
	b.FillBytes(out)
	a, _ := netip.AddrFromSlice(out)
	return a
}

func offsetOf(p netip.Prefix, a netip.Addr) (uint64, bool) {
	if !p.IsValid() || !p.Contains(a) {
		return 0, false
	}
	d := new(big.Int).Sub(new(big.Int).SetBytes(a.AsSlice()), new(big.Int).SetBytes(p.Addr().AsSlice()))
	if !d.IsUint64() {
		return 0, false
	}
	return d.Uint64(), true
}

// lookup returns the addresses for a domain, allocating them if needed.
// ok is false only when every offset is held by an open connection.
func (p *pool) lookup(domain string) (v4, v6 netip.Addr, ok bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	e := p.byDomain[domain]
	if e == nil {
		off, found := p.freeOffset()
		if !found {
			return netip.Addr{}, netip.Addr{}, false
		}
		e = &entry{domain: domain, offset: off}
		e.elem = p.lru.PushFront(e)
		p.byDomain[domain], p.byOffset[off] = e, e
	} else {
		p.lru.MoveToFront(e.elem)
	}
	return addrAt(p.v4, e.offset), addrAt(p.v6, e.offset), true
}

func (p *pool) freeOffset() (uint64, bool) {
	if uint64(len(p.byOffset)) < p.size {
		for {
			off := p.next
			p.next = p.next%p.size + 1
			if p.byOffset[off] == nil {
				return off, true
			}
		}
	}
	for el := p.lru.Back(); el != nil; el = el.Prev() {
		e := el.Value.(*entry)
		if e.refs == 0 {
			p.lru.Remove(el)
			delete(p.byDomain, e.domain)
			delete(p.byOffset, e.offset)
			return e.offset, true
		}
	}
	return 0, false
}

// contains reports whether a is in one of the pools.
func (p *pool) contains(a netip.Addr) bool { return p.v4.Contains(a) || p.v6.Contains(a) }

// resolve maps a fake address back to its domain and holds the entry
// until release is called.
func (p *pool) resolve(a netip.Addr) (domain string, release func(), ok bool) {
	off, ok := offsetOf(p.v4, a)
	if !ok {
		off, ok = offsetOf(p.v6, a)
	}
	if !ok {
		return "", nil, false
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	e := p.byOffset[off]
	if e == nil {
		return "", nil, false
	}
	e.refs++
	p.lru.MoveToFront(e.elem)
	var once sync.Once
	return e.domain, func() {
		once.Do(func() {
			p.mu.Lock()
			e.refs--
			p.mu.Unlock()
		})
	}, true
}

const (
	typeA    = 1
	typeAAAA = 28
	classIN  = 1

	rcodeServFail = 2
	rcodeNotImp   = 4
)

// question is the parsed single question of a query.
type question struct {
	name  string
	qtype uint16
	end   int // offset just past the question
}

// parseQuery accepts a standard query with exactly one question.
func parseQuery(msg []byte) (question, bool) {
	if len(msg) < 12 {
		return question{}, false
	}
	flags := binary.BigEndian.Uint16(msg[2:4])
	if flags&0x8000 != 0 || flags&0x7800 != 0 || binary.BigEndian.Uint16(msg[4:6]) != 1 {
		return question{}, false
	}
	var labels []string
	off := 12
	for {
		if off >= len(msg) {
			return question{}, false
		}
		l := int(msg[off])
		off++
		if l == 0 {
			break
		}
		if l&0xc0 != 0 || off+l > len(msg) {
			return question{}, false
		}
		labels = append(labels, string(msg[off:off+l]))
		off += l
	}
	if off+4 > len(msg) {
		return question{}, false
	}
	q := question{
		name:  strings.ToLower(strings.Join(labels, ".")),
		qtype: binary.BigEndian.Uint16(msg[off : off+2]),
		end:   off + 4,
	}
	if binary.BigEndian.Uint16(msg[off+2:off+4]) != classIN {
		q.qtype = 0
	}
	return q, true
}

// answer builds a response to query with the given records, which must
// all be of the question's type, or with an error rcode.
func answer(query []byte, q question, rcode uint16, ttl uint32, addrs ...netip.Addr) []byte {
	resp := make([]byte, 12, q.end+len(addrs)*28)
	copy(resp, query[:2])
	flags := uint16(0x8080) | binary.BigEndian.Uint16(query[2:4])&0x0100 | rcode // QR, RA, RD copied
	binary.BigEndian.PutUint16(resp[2:4], flags)
	binary.BigEndian.PutUint16(resp[4:6], 1)
	binary.BigEndian.PutUint16(resp[6:8], uint16(len(addrs)))
	resp = append(resp, query[12:q.end]...)
	for _, a := range addrs {
		rdata := a.AsSlice()
		resp = binary.BigEndian.AppendUint16(resp, 0xc00c) // name: pointer to the question
		resp = binary.BigEndian.AppendUint16(resp, q.qtype)
		resp = binary.BigEndian.AppendUint16(resp, classIN)
		resp = binary.BigEndian.AppendUint32(resp, ttl)
		resp = binary.BigEndian.AppendUint16(resp, uint16(len(rdata)))
		resp = append(resp, rdata...)
	}
	return resp
}
