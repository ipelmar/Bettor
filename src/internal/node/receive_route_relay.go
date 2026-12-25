package node

import (
	"context"
	"crypto/rand"
	"errors"
	"net"
	"sync"
	"time"

	"bettor/src/internal/directoryrecords"
	"bettor/src/internal/wire"
	"github.com/libp2p/go-libp2p/core/routing"
)

const maxPendingReceiveCircuits = 16

type circuitCommand struct {
	Action  string
	Mailbox string
	Handle  [32]byte
	Record  []byte
}

type directoryStore struct{ routing.ValueStore }

type receiveRouteTable struct {
	mu      sync.Mutex
	pending map[[32]byte]*preparedReceiveCircuit
}

type preparedReceiveCircuit struct {
	handle  [32]byte
	expires time.Time
	join    chan net.Conn
	done    chan struct{}
}

func (table *receiveRouteTable) reserve() (*preparedReceiveCircuit, error) {
	table.mu.Lock()
	defer table.mu.Unlock()
	if len(table.pending) >= maxPendingReceiveCircuits {
		return nil, errors.New("Relaytor preparedCircuit capacity reached")
	}
	preparedCircuit := &preparedReceiveCircuit{expires: time.Now().Add(directoryrecords.OfferLifetime), join: make(chan net.Conn), done: make(chan struct{})}
	for {
		rand.Read(preparedCircuit.handle[:])
		if _, exists := table.pending[preparedCircuit.handle]; !exists {
			break
		}
	}
	if table.pending == nil {
		table.pending = make(map[[32]byte]*preparedReceiveCircuit)
	}
	table.pending[preparedCircuit.handle] = preparedCircuit
	return preparedCircuit, nil
}

func (table *receiveRouteTable) claim(handle [32]byte) (*preparedReceiveCircuit, error) {
	table.mu.Lock()
	defer table.mu.Unlock()
	preparedCircuit := table.pending[handle]
	if preparedCircuit == nil || !time.Now().Before(preparedCircuit.expires) {
		return nil, errors.New("Relaytor preparedCircuit unavailable")
	}
	delete(table.pending, handle)
	return preparedCircuit, nil
}

func (table *receiveRouteTable) release(preparedCircuit *preparedReceiveCircuit) {
	table.mu.Lock()
	defer table.mu.Unlock()
	if table.pending[preparedCircuit.handle] == preparedCircuit {
		delete(table.pending, preparedCircuit.handle)
	}
	close(preparedCircuit.done)
}

func (localNode *RelayNode) handleCircuitCommand(identity *RelayIdentityRound, layer net.Conn, command circuitCommand) error {
	if err := identity.Err(); err != nil {
		return err
	}
	connection := &wire.CellConn{Conn: layer}
	trafficContext := identity.circuitContext()
	switch command.Action {
	case "prepare":
		if command.Mailbox != "" || command.Handle != ([32]byte{}) || len(command.Record) != 0 {
			return errors.New("invalid receive route request")
		}
		return localNode.prepareReceiveCircuit(trafficContext, connection)
	case "provider-publish", "provider-lookup":
		if command.Handle != ([32]byte{}) || !directoryrecords.IsProviderKey(command.Mailbox) {
			return errors.New("invalid Bettor-IPFS provider key")
		}
		directory := localNode.directory.Load()
		if directory == nil {
			return errors.New("directory unavailable")
		}
		if err := wire.WriteFrame(layer, true); err != nil {
			return err
		}
		ctx, cancel := context.WithTimeout(trafficContext, 8*time.Second)
		defer cancel()
		if command.Action == "provider-publish" {
			if err := (directoryrecords.ProviderValidator{}).Validate(command.Mailbox, command.Record); err != nil {
				return err
			}
			if err := directory.PutValue(ctx, command.Mailbox, command.Record); err != nil {
				return err
			}
			return wire.WriteFrame(connection, true)
		}
		record, err := directory.GetValue(ctx, command.Mailbox)
		if err != nil && !errors.Is(err, routing.ErrNotFound) {
			return err
		}
		return wire.WriteFrame(connection, record)
	case "publish":
		if command.Handle != ([32]byte{}) || !directoryrecords.IsMailbox(command.Mailbox) || len(command.Record) > directoryrecords.MaxRecordSize {
			return errors.New("invalid directory publication")
		}
		directory := localNode.directory.Load()
		if directory == nil {
			return errors.New("directory unavailable")
		}
		if err := (directoryrecords.Validator{}).Validate(command.Mailbox, command.Record); err != nil {
			return err
		}
		if err := wire.WriteFrame(layer, true); err != nil {
			return err
		}
		ctx, cancel := context.WithTimeout(trafficContext, 8*time.Second)
		defer cancel()
		if err := directory.PutValue(ctx, command.Mailbox, command.Record); err != nil {
			return err
		}
		return wire.WriteFrame(connection, true)

	case "lookup":
		if command.Handle != ([32]byte{}) || !directoryrecords.IsMailbox(command.Mailbox) {
			return errors.New("invalid Relaytor mailbox")
		}
		directory := localNode.directory.Load()
		if directory == nil {
			return errors.New("Relaytor directory unavailable")
		}
		ctx, cancel := context.WithTimeout(trafficContext, 8*time.Second)
		defer cancel()
		record, err := directory.GetValue(ctx, command.Mailbox)
		if err != nil && !errors.Is(err, routing.ErrNotFound) {
			return err
		}
		if len(record) > directoryrecords.MaxRecordSize {
			return errors.New("Relaytor directory response too large")
		}
		if err := wire.WriteFrame(layer, true); err != nil {
			return err
		}
		return wire.WriteFrame(connection, record)
	case "inbox-publish", "inbox-lookup":
		if command.Handle != ([32]byte{}) || !directoryrecords.IsInboxMailbox(command.Mailbox) || len(command.Record) > directoryrecords.MaxRecordSize {
			return errors.New("invalid Relaytor inbox request")
		}
		directory := localNode.directory.Load()
		if directory == nil {
			return errors.New("Relaytor directory unavailable")
		}
		if err := wire.WriteFrame(layer, true); err != nil {
			return err
		}
		ctx, cancel := context.WithTimeout(trafficContext, 8*time.Second)
		defer cancel()
		if command.Action == "inbox-publish" {
			if err := (directoryrecords.InboxValidator{}).Validate(command.Mailbox, command.Record); err != nil {
				return err
			}
			if err := directory.PutValue(ctx, command.Mailbox, command.Record); err != nil {
				return err
			}
			return wire.WriteFrame(connection, true)
		}
		record, err := directory.GetValue(ctx, command.Mailbox)
		if err != nil && !errors.Is(err, routing.ErrNotFound) {
			return err
		}
		if len(record) > directoryrecords.MaxRecordSize {
			return errors.New("Relaytor inbox response too large")
		}
		return wire.WriteFrame(connection, record)
	case "join":
		if command.Mailbox != "" || command.Handle == ([32]byte{}) {
			return errors.New("invalid Relaytor handle")
		}
		return localNode.attachReceiveCircuit(trafficContext, connection, command.Handle)
	default:
		return errors.New("unknown Relaytor command")
	}
}

func (localNode *RelayNode) prepareReceiveCircuit(ctx context.Context, connection *wire.CellConn) error {
	preparedCircuit, err := localNode.receiveCircuits.reserve()
	if err != nil {
		return err
	}
	defer localNode.receiveCircuits.release(preparedCircuit)
	if err := wire.WriteFrame(connection.Conn, true); err != nil {
		return err
	}
	if err := wire.WriteFrame(connection, preparedCircuit.handle); err != nil {
		return err
	}
	if err := wire.WriteFrame(connection, true); err != nil {
		return err
	}
	if err := connection.SetDeadline(preparedCircuit.expires.Add(15 * time.Second)); err != nil {
		return err
	}
	timer := time.NewTimer(time.Until(preparedCircuit.expires))
	defer timer.Stop()
	select {
	case other := <-preparedCircuit.join:
		if err := wire.WriteFrame(connection, true); err != nil {
			return err
		}
		if err := connection.SetDeadline(time.Time{}); err != nil {
			return err
		}
		forwardBidirectionalTraffic(connection, other)
		return nil
	case <-timer.C:
		return errors.New("Relaytor offer expired")
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (localNode *RelayNode) attachReceiveCircuit(ctx context.Context, connection *wire.CellConn, handle [32]byte) error {
	preparedCircuit, err := localNode.receiveCircuits.claim(handle)
	if err != nil {
		return err
	}
	if err := wire.WriteFrame(connection.Conn, true); err != nil {
		return err
	}
	if err := connection.SetDeadline(time.Time{}); err != nil {
		return err
	}
	timer := time.NewTimer(time.Until(preparedCircuit.expires))
	defer timer.Stop()
	select {
	case preparedCircuit.join <- connection:
		select {
		case <-preparedCircuit.done:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	case <-preparedCircuit.done:
		return errors.New("Relaytor offer is no longer available")
	case <-timer.C:
		return errors.New("Relaytor offer expired")
	case <-ctx.Done():
		return ctx.Err()
	}
}
