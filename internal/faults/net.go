package faults

import (
	"context"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// DialOptions returns the dial options that put the controller's network faults
// on a connection.
func (c *Controller) DialOptions() []grpc.DialOption {
	return []grpc.DialOption{
		grpc.WithChainUnaryInterceptor(c.unary),
		grpc.WithChainStreamInterceptor(c.stream),
	}
}

type netPlan struct {
	dropRequest, dropResponse bool
	delay                     time.Duration
}

func (c *Controller) planNet(method string) netPlan {
	c.mu.Lock()
	defer c.mu.Unlock()
	n := c.net
	if n.Match != nil && !n.Match(method) {
		return netPlan{}
	}
	var p netPlan
	switch {
	case c.roll(n.DropRequest):
		p.dropRequest = true
		c.note("drop-request", "%s", method)
	case c.roll(n.DropResponse):
		p.dropResponse = true
		c.note("drop-response", "%s", method)
	}
	if n.MaxDelay > 0 && (n.DelayProb == 0 || c.roll(n.DelayProb)) {
		p.delay = time.Duration(c.rng.Int63n(int64(n.MaxDelay)) + 1)
		c.note("delay", "%s: %v", method, p.delay)
	}
	return p
}

func wait(ctx context.Context, d time.Duration) error {
	if d <= 0 {
		return nil
	}
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return status.FromContextError(ctx.Err()).Err()
	case <-t.C:
		return nil
	}
}

func (c *Controller) unary(ctx context.Context, method string, req, reply any, cc *grpc.ClientConn, invoker grpc.UnaryInvoker, opts ...grpc.CallOption) error {
	p := c.planNet(method)
	if p.dropRequest {
		return status.Error(codes.Unavailable, "faults: request dropped")
	}
	if err := invoker(ctx, method, req, reply, cc, opts...); err != nil {
		return err
	}
	if p.dropResponse {
		return status.Error(codes.Unavailable, "faults: response dropped")
	}
	return wait(ctx, p.delay)
}

func (c *Controller) stream(ctx context.Context, desc *grpc.StreamDesc, cc *grpc.ClientConn, method string, streamer grpc.Streamer, opts ...grpc.CallOption) (grpc.ClientStream, error) {
	p := c.planNet(method)
	if p.dropRequest {
		return nil, status.Error(codes.Unavailable, "faults: request dropped")
	}
	if err := wait(ctx, p.delay); err != nil {
		return nil, err
	}
	return streamer(ctx, desc, cc, method, opts...)
}
