package main

import (
	"errors"
	"net"
	"sync"
	"time"

	"backtestgateway/control"
)

type multiplexResult struct {
	reply *control.Reply
	err   error
}

type multiplexConnection struct {
	conn    net.Conn
	writeMu sync.Mutex
	mu      sync.Mutex
	nextID  uint64
	pending map[uint64]chan multiplexResult
	failed  error
}

func (session *multiplexConnection) fail(err error) {
	session.mu.Lock()
	defer session.mu.Unlock()
	if session.failed != nil {
		return
	}
	session.failed = err
	session.conn.Close()
	for id, waiter := range session.pending {
		waiter <- multiplexResult{err: err}
		delete(session.pending, id)
	}
}

func (session *multiplexConnection) read() {
	for {
		reply, err := readReply(session.conn)
		if err != nil {
			session.fail(err)
			return
		}
		session.mu.Lock()
		waiter := session.pending[reply.RequestId]
		delete(session.pending, reply.RequestId)
		if waiter != nil {
			waiter <- multiplexResult{reply: reply}
		}
		session.mu.Unlock()
		if waiter == nil {
			session.fail(errors.New("Unexpected engine request ID"))
			return
		}
	}
}

func (client *engineClient) multiplexSession() (*multiplexConnection, error) {
	client.mu.Lock()
	defer client.mu.Unlock()
	if client.mux != nil {
		client.mux.mu.Lock()
		failed := client.mux.failed
		client.mux.mu.Unlock()
		if failed == nil {
			return client.mux, nil
		}
	}
	conn, err := net.DialTimeout("unix", client.socket, 3*time.Second)
	if err != nil {
		return nil, err
	}
	session := &multiplexConnection{conn: conn, pending: make(map[uint64]chan multiplexResult)}
	client.mux = session
	go session.read()
	return session, nil
}

func (client *engineClient) callMux(request *control.Request) (*control.Reply, error) {
	session, err := client.multiplexSession()
	if err != nil {
		return nil, err
	}
	waiter := make(chan multiplexResult, 1)
	session.mu.Lock()
	if session.failed != nil {
		err = session.failed
		session.mu.Unlock()
		return nil, err
	}
	session.nextID++
	request.RequestId = session.nextID
	session.pending[request.RequestId] = waiter
	session.mu.Unlock()
	session.writeMu.Lock()
	session.conn.SetWriteDeadline(time.Now().Add(5 * time.Second))
	err = writeRequest(session.conn, request)
	session.writeMu.Unlock()
	if err != nil {
		session.fail(err)
		return nil, err
	}
	timer := time.NewTimer(2 * time.Minute)
	defer timer.Stop()
	select {
	case result := <-waiter:
		if result.err != nil {
			return nil, result.err
		}
		if result.reply.Version != 1 {
			return nil, errors.New("incompatible Rust protocol")
		}
		if result.reply.Error != "" {
			return nil, errors.New(result.reply.Error)
		}
		return result.reply, nil
	case <-timer.C:
		err = errors.New("Engine request timed out")
		session.fail(err)
		return nil, err
	}
}
