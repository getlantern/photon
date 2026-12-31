package transport

import (
	"context"
	"errors"
	"net"
	"net/netip"
)

// addSocket transfers a concrete bound socket into an address-aware actor.
// The socket set and endpoint address registry change on the owner goroutine.
// Rejected additions do not change socket ownership. Concurrent runtime close
// may close an accepted socket before this call returns. Retired addresses are
// not reused (openSocket), and at most 64 sockets are registered at a time.
func (s *UDPServer) addSocket(ctx context.Context, socket *net.UDPConn) error {
	return s.addOpened(ctx, socket, openedSocket{})
}

// addOpened is addSocket for a socket opened for by's path, if by names one.
func (s *UDPServer) addOpened(ctx context.Context, socket *net.UDPConn, by openedSocket) error {
	if socket == nil {
		return errors.New("quic: nil socket")
	}
	address := canonicalPeer(socket.LocalAddr().(*net.UDPAddr).AddrPort())
	if _, err := canonicalPathTuple(address, address); err != nil {
		return err
	}
	return s.Do(ctx, func(e *ServerEndpoint) error {
		if e.networks == nil {
			return errors.New("quic: socket registration requires address-aware owner")
		}
		check := func() error {
			select {
			case <-s.stop:
				return ErrEndpointClosed
			default:
			}
			if s.readers.Load() == 0 {
				return ErrEndpointClosed
			}
			if s.sockets[address] != nil {
				return errDuplicateSocket
			}
			return nil
		}
		// Refuse what can be refused before closing a socket to make room.
		s.socketMu.Lock()
		err := check()
		s.socketMu.Unlock()
		if err != nil {
			return err
		}
		full := len(e.locals) >= maxSockets
		late := netip.AddrPort{}
		if full {
			if late = s.lateSocket(e); !late.IsValid() {
				return errSocketLimit
			}
		}
		if err := configureUDPSocket(socket); err != nil {
			return err
		}
		if full {
			_ = s.removeSocketOnOwner(e, late)
		}
		s.socketMu.Lock()
		defer s.socketMu.Unlock()
		err = check() // the endpoint may have been stopped meanwhile
		if err == nil && len(e.locals) >= maxSockets {
			err = errSocketLimit
		}
		if err != nil {
			disableUDPErrorQueue(socket)
			return err
		}
		configureReceiveECN(socket)
		configureSocketBuffers(socket)
		s.dropRetiredWriters(e)
		s.sockets[address] = socket
		e.locals[address] = true
		if by.conn != nil {
			s.recordOpened(address, by)
		}
		e.socketsVersion++
		s.readers.Add(1)
		go s.readSocket(socket, address, s.packets)
		return nil
	})
}

const maxSockets = 64

// portTries bounds how often openSocket asks for another port. The ports it
// was refused are held, so even with half of them retired, the chance of
// getting none is under one in 2^64.
const portTries = 64

var errSocketLimit = errors.New("quic: socket limit reached")

var errDuplicateSocket = errors.New("quic: duplicate socket address")

// listenUDP is net.ListenUDP, except in tests.
var listenUDP = net.ListenUDP

// openSocket binds a socket to local and registers it as opened for by's path. With port zero the
// system can choose one that a retired socket had, which stays taken: a late
// error or close meant for the old socket would hit the new one. So it chooses
// again, holding the ports refused so that none comes back.
func (s *UDPServer) openSocket(ctx context.Context, local netip.AddrPort, by openedSocket) (*net.UDPConn, netip.AddrPort, error) {
	network := "udp6"
	if local.Addr().Unmap().Is4() {
		network = "udp4"
	}
	for tries := 0; ; tries++ {
		socket, err := listenUDP(network, net.UDPAddrFromAddrPort(local))
		if err != nil {
			return nil, netip.AddrPort{}, err
		}
		err = s.addOpened(ctx, socket, by)
		if err == nil {
			return socket, canonicalPeer(socket.LocalAddr().(*net.UDPAddr).AddrPort()), nil
		}
		defer socket.Close()
		if !errors.Is(err, errDuplicateSocket) || local.Port() != 0 || tries == portTries {
			return nil, netip.AddrPort{}, err
		}
	}
}

// closeFailedSocket closes a socket whose reader ended with an error, unless
// it is borrowed: nothing reads or registers it any more, so nothing else
// would before the runtime closes. Owner only.
func (s *UDPServer) closeFailedSocket(address netip.AddrPort) {
	s.socketMu.Lock()
	defer s.socketMu.Unlock()
	if socket := s.sockets[address]; socket != nil && (s.borrowedSocket == nil || address != s.primaryAddress) {
		socket.Close()
	}
}

var errSocketRemoved = errors.New("quic: local UDP socket removed")

// removeSocket closes a registered socket and abandons its paths on the owner
// goroutine. Removal is idempotent for retired addresses. Keep one local socket
// registered; Close is the operation for terminating the entire runtime. The
// closed socket remains in the lifetime registry until address reuse is supported.
func (s *UDPServer) removeSocket(ctx context.Context, address netip.AddrPort) error {
	address = canonicalPeer(address)
	return s.Do(ctx, func(e *ServerEndpoint) error {
		return s.removeSocketOnOwner(e, address)
	})
}

// removeSocketOnOwner requires the serialized endpoint owner.
func (s *UDPServer) removeSocketOnOwner(e *ServerEndpoint, address netip.AddrPort) error {
	if e.networks == nil {
		return errors.New("quic: socket removal requires address-aware owner")
	}
	s.socketMu.Lock()
	socket := s.sockets[address]
	s.socketMu.Unlock()
	if socket == nil {
		return errors.New("quic: unknown local socket")
	}
	if s.borrowedSocket != nil && address == s.primaryAddress {
		return errors.New("quic: cannot remove borrowed primary socket")
	}
	if !e.locals[address] {
		return nil
	}
	if len(e.locals) <= 1 {
		return errors.New("quic: use Close to remove the last socket")
	}
	err := socket.Close()
	if err != nil && !errors.Is(err, net.ErrClosed) {
		return err
	}
	delete(s.opened, address)
	e.failLocalSocket(address, errSocketRemoved)
	return nil
}
