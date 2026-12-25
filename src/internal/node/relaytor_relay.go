package node

import (
	"context"
	"crypto/rand"
	"errors"
	"net"
	"sync"
	"time"

	"bettor/src/internal/relaytor"
	"bettor/src/internal/wire"
	"github.com/libp2p/go-libp2p/core/routing"
)

const maxPendingMeetings = 16

type relaytorCommand struct {
	Action  string
	Mailbox string
	Handle  [32]byte
	Record  []byte
}

type relaytorDirectory struct{ routing.ValueStore }

type meetingTable struct {
	mu      sync.Mutex
	pending map[[32]byte]*pendingMeeting
}

type pendingMeeting struct {
	handle  [32]byte
	expires time.Time
	join    chan net.Conn
	done    chan struct{}
}

func (table *meetingTable) reserve() (*pendingMeeting, error) {
	table.mu.Lock()
	defer table.mu.Unlock()
	if len(table.pending) >= maxPendingMeetings {
		return nil, errors.New("Relaytor meeting capacity reached")
	}
	meeting := &pendingMeeting{expires: time.Now().Add(relaytor.OfferLifetime), join: make(chan net.Conn), done: make(chan struct{})}
	for {
		rand.Read(meeting.handle[:])
		if _, exists := table.pending[meeting.handle]; !exists {
			break
		}
	}
	if table.pending == nil {
		table.pending = make(map[[32]byte]*pendingMeeting)
	}
	table.pending[meeting.handle] = meeting
	return meeting, nil
}

func (table *meetingTable) claim(handle [32]byte) (*pendingMeeting, error) {
	table.mu.Lock()
	defer table.mu.Unlock()
	meeting := table.pending[handle]
	if meeting == nil || !time.Now().Before(meeting.expires) {
		return nil, errors.New("Relaytor meeting unavailable")
	}
	delete(table.pending, handle)
	return meeting, nil
}

func (table *meetingTable) release(meeting *pendingMeeting) {
	table.mu.Lock()
	defer table.mu.Unlock()
	if table.pending[meeting.handle] == meeting {
		delete(table.pending, meeting.handle)
	}
	close(meeting.done)
}

func (localNode *RelayNode) handleRelaytorCommand(identity *RelayIdentityRound, layer net.Conn, command relaytorCommand) error {
	if err := identity.Err(); err != nil {
		return err
	}
	connection := &wire.CellConn{Conn: layer}
	trafficContext := identity.circuitContext()
	switch command.Action {
	case "listen", "lookup":
		if command.Handle != ([32]byte{}) || !relaytor.IsMailbox(command.Mailbox) {
			return errors.New("invalid Relaytor mailbox")
		}
		directory := localNode.directory.Load()
		if directory == nil {
			return errors.New("Relaytor directory unavailable")
		}
		if command.Action == "listen" {
			return localNode.publishRelaytorOffer(trafficContext, connection, directory, command.Mailbox)
		}
		ctx, cancel := context.WithTimeout(trafficContext, 8*time.Second)
		defer cancel()
		record, err := directory.GetValue(ctx, command.Mailbox)
		if err != nil && !errors.Is(err, routing.ErrNotFound) {
			return err
		}
		if len(record) > relaytor.MaxRecordSize {
			return errors.New("Relaytor directory response too large")
		}
		if err := wire.WriteFrame(layer, true); err != nil {
			return err
		}
		return wire.WriteFrame(connection, record)
	case "inbox-publish", "inbox-lookup":
		if command.Handle != ([32]byte{}) || !relaytor.IsInboxMailbox(command.Mailbox) || len(command.Record) > relaytor.MaxRecordSize {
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
			if err := (relaytor.InboxValidator{}).Validate(command.Mailbox, command.Record); err != nil {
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
		if len(record) > relaytor.MaxRecordSize {
			return errors.New("Relaytor inbox response too large")
		}
		return wire.WriteFrame(connection, record)
	case "join":
		if command.Mailbox != "" || command.Handle == ([32]byte{}) {
			return errors.New("invalid Relaytor handle")
		}
		return localNode.joinRelaytorMeeting(trafficContext, connection, command.Handle)
	default:
		return errors.New("unknown Relaytor command")
	}
}

func (localNode *RelayNode) publishRelaytorOffer(ctx context.Context, connection *wire.CellConn, directory *relaytorDirectory, mailbox string) error {
	meeting, err := localNode.meetings.reserve()
	if err != nil {
		return err
	}
	defer localNode.meetings.release(meeting)
	if err := wire.WriteFrame(connection.Conn, true); err != nil {
		return err
	}
	if err := wire.WriteFrame(connection, meeting.handle); err != nil {
		return err
	}
	var record []byte
	if err := wire.ReadFrame(connection, &record); err != nil {
		return err
	}
	if err := (relaytor.Validator{}).Validate(mailbox, record); err != nil {
		return err
	}
	publishContext, cancel := context.WithTimeout(ctx, 8*time.Second)
	err = directory.PutValue(publishContext, mailbox, record)
	cancel()
	if err != nil {
		return err
	}
	if err := wire.WriteFrame(connection, true); err != nil {
		return err
	}
	if err := connection.SetDeadline(meeting.expires.Add(15 * time.Second)); err != nil {
		return err
	}
	timer := time.NewTimer(time.Until(meeting.expires))
	defer timer.Stop()
	select {
	case other := <-meeting.join:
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

func (localNode *RelayNode) joinRelaytorMeeting(ctx context.Context, connection *wire.CellConn, handle [32]byte) error {
	meeting, err := localNode.meetings.claim(handle)
	if err != nil {
		return err
	}
	if err := wire.WriteFrame(connection.Conn, true); err != nil {
		return err
	}
	if err := connection.SetDeadline(time.Time{}); err != nil {
		return err
	}
	timer := time.NewTimer(time.Until(meeting.expires))
	defer timer.Stop()
	select {
	case meeting.join <- connection:
		select {
		case <-meeting.done:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	case <-meeting.done:
		return errors.New("Relaytor offer is no longer available")
	case <-timer.C:
		return errors.New("Relaytor offer expired")
	case <-ctx.Done():
		return ctx.Err()
	}
}
