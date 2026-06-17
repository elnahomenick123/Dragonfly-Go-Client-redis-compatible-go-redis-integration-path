package pool

import (
	"context"
	"net"
	"sync/atomic"
	"time"

	"github.com/redis/go-redis/v9/internal/proto"
)

var (
	_ = proto.Reader{}
	_ = proto.Writer{}
)

type Conn struct {
	netConn net.Conn

	rd *proto.Reader
	wr *proto.Writer

	createdAt time.Time
	usedAt    atomic.Value

	inited bool
	pooled bool

	netErr atomic.Value
}

func NewConn(netConn net.Conn) *Conn {
	cn := &Conn{
		netConn:   netConn,
		createdAt: time.Now(),
	}
	cn.rd = proto.NewReader(netConn)
	cn.wr = proto.NewWriter(netConn)
	cn.SetUsedAt(time.Now())
	return cn
}

func (cn *Conn) UsedAt() time.Time {
	return cn.usedAt.Load().(time.Time)
}

func (cn *Conn) SetUsedAt(tm time.Time) {
	cn.usedAt.Store(tm)
}

func (cn *Conn) SetNetErr(err error) {
	cn.netErr.Store(err)
}

func (cn *Conn) netErr() error {
	err := cn.netErr.Load()
	if err != nil {
		return err.(error)
	}
	return nil
}

func (cn *Conn) bad() bool {
	return cn.netErr() != nil
}

func (cn *Conn) Close() error {
	return cn.netConn.Close()
}

func (cn *Conn) WithWriter(ctx context.Context, timeout time.Duration, fn func(wr *proto.Writer) error) error {
	if err := ctx.Err(); err != nil {
		return err
	}

	var done chan struct{}
	if ctx.Done() != nil {
		done = make(chan struct{})
		go func() {
			select {
			case <-ctx.Done():
				_ = cn.netConn.SetWriteDeadline(time.Unix(1, 0))
			case <-done:
			}
		}()
	}

	if err := cn.netConn.SetWriteDeadline(cn.deadline(ctx, timeout)); err != nil {
		if done != nil {
			close(done)
		}
		return err
	}

	err := fn(cn.wr)

	if done != nil {
		close(done)
	}

	if err != nil {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		return err
	}
	return nil
}

func (cn *Conn) WithReader(ctx context.Context, timeout time.Duration, fn func(rd *proto.Reader) error) error {
	if err := ctx.Err(); err != nil {
		return err
	}

	var done chan struct{}
	if ctx.Done() != nil {
		done = make(chan struct{})
		go func() {
			select {
			case <-ctx.Done():
				_ = cn.netConn.SetReadDeadline(time.Unix(1, 0))
			case <-done:
			}
		}()
	}

	if err := cn.netConn.SetReadDeadline(cn.deadline(ctx, timeout)); err != nil {
		if done != nil {
			close(done)
		}
		return err
	}

	err := fn(cn.rd)

	if done != nil {
		close(done)
	}

	if err != nil {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		return err
	}
	return nil
}

func (cn *Conn) deadline(ctx context.Context, timeout time.Duration) time.Time {
	tm := time.Now()
	cn.createdAt = tm

	if timeout > 0 {
		tm = tm.Add(timeout)
	}

	if ctx != nil {
		if deadline, ok := ctx.Deadline(); ok {
			if timeout == 0 || deadline.Before(tm) {
				return deadline
			}
		}
	}

	return tm
}
