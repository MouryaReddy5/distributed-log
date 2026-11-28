// Package cluster runs a controller and several brokers in one process, each
// on its own TCP port on 127.0.0.1, with helpers to kill and restart them. It
// is used by the integration tests.
package cluster

import (
	"context"
	"fmt"
	"log"
	"os"
	"path/filepath"
	"sync"
	"time"

	"github.com/MouryaReddy5/distributed-log/client"
	"github.com/MouryaReddy5/distributed-log/internal/broker"
	"github.com/MouryaReddy5/distributed-log/internal/controller"
	"github.com/MouryaReddy5/distributed-log/internal/storage"
)

// Options configures a test cluster.
type Options struct {
	Brokers           int
	SessionTimeout    time.Duration // controller: broker session timeout
	HeartbeatInterval time.Duration // broker -> controller
	ReplicaLagMax     time.Duration
	MinInsyncReplicas int
	Log               storage.Config
	Logf              func(string, ...any)
}

func (o *Options) defaults() {
	if o.Brokers == 0 {
		o.Brokers = 3
	}
	if o.SessionTimeout == 0 {
		o.SessionTimeout = time.Second
	}
	if o.HeartbeatInterval == 0 {
		o.HeartbeatInterval = 50 * time.Millisecond
	}
	if o.ReplicaLagMax == 0 {
		o.ReplicaLagMax = time.Second
	}
	if o.MinInsyncReplicas == 0 {
		o.MinInsyncReplicas = 2
	}
	if o.Log.SegmentBytes == 0 {
		o.Log = storage.Config{SegmentBytes: 1 << 20, Fsync: storage.FsyncNever}
	}
	if o.Logf == nil {
		if os.Getenv("DLOG_DEBUG") != "" {
			o.Logf = log.Printf
		} else {
			o.Logf = func(string, ...any) {}
		}
	}
}

// Cluster is a running in-process cluster.
type Cluster struct {
	opts Options
	dir  string

	mu             sync.Mutex
	ctrl           *controller.Controller
	controllerAddr string
	brokers        map[int32]*broker.Broker
}

// Start starts a controller and opts.Brokers brokers (ids 1..N) under dir and
// waits until all brokers have registered.
func Start(dir string, opts Options) (*Cluster, error) {
	opts.defaults()
	c := &Cluster{opts: opts, dir: dir, brokers: map[int32]*broker.Broker{}}
	ctrl, err := controller.Start(c.controllerConfig("127.0.0.1:0"))
	if err != nil {
		return nil, err
	}
	c.ctrl = ctrl
	c.controllerAddr = ctrl.Addr()
	for i := 1; i <= opts.Brokers; i++ {
		if err := c.startBroker(int32(i)); err != nil {
			c.Close()
			return nil, err
		}
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := c.WaitForBrokers(ctx, opts.Brokers); err != nil {
		c.Close()
		return nil, err
	}
	return c, nil
}

func (c *Cluster) controllerConfig(addr string) controller.Config {
	return controller.Config{
		Addr: addr, DataDir: filepath.Join(c.dir, "controller"),
		SessionTimeout: c.opts.SessionTimeout, CheckInterval: 20 * time.Millisecond, Logf: c.opts.Logf,
	}
}

func (c *Cluster) startBroker(id int32) error {
	b, err := broker.Start(broker.Config{
		ID: id, Addr: "127.0.0.1:0", DataDir: filepath.Join(c.dir, fmt.Sprintf("broker-%d", id)),
		ControllerAddr: c.controllerAddr, Log: c.opts.Log,
		HeartbeatInterval: c.opts.HeartbeatInterval, ReplicaLagMax: c.opts.ReplicaLagMax,
		MinInsyncReplicas: c.opts.MinInsyncReplicas, ReplicaFetchWait: 200 * time.Millisecond,
		RetentionInterval: time.Hour, Logf: c.opts.Logf,
	})
	if err != nil {
		return err
	}
	c.mu.Lock()
	c.brokers[id] = b
	c.mu.Unlock()
	return nil
}

// ControllerAddr returns the controller's address.
func (c *Cluster) ControllerAddr() string { return c.controllerAddr }

// Broker returns a running broker, or nil if it is stopped.
func (c *Cluster) Broker(id int32) *broker.Broker {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.brokers[id]
}

// Bootstrap returns the addresses of the controller and all running brokers.
func (c *Cluster) Bootstrap() []string {
	c.mu.Lock()
	defer c.mu.Unlock()
	addrs := []string{c.controllerAddr}
	for _, b := range c.brokers {
		addrs = append(addrs, b.Addr())
	}
	return addrs
}

// Client returns a new client bootstrapped from the cluster.
func (c *Cluster) Client() *client.Client { return client.New(c.Bootstrap()...) }

// Kill stops broker id abruptly.
func (c *Cluster) Kill(id int32) {
	c.mu.Lock()
	b := c.brokers[id]
	delete(c.brokers, id)
	c.mu.Unlock()
	if b != nil {
		b.Close()
	}
}

// Restart starts a killed broker again on a new port with its old data.
func (c *Cluster) Restart(id int32) error { return c.startBroker(id) }

// KillController stops the controller.
func (c *Cluster) KillController() {
	c.mu.Lock()
	ctrl := c.ctrl
	c.ctrl = nil
	c.mu.Unlock()
	if ctrl != nil {
		ctrl.Close()
	}
}

// RestartController starts the controller again on the same address.
func (c *Cluster) RestartController() error {
	var err error
	for i := 0; i < 50; i++ { // the port may take a moment to free up
		var ctrl *controller.Controller
		if ctrl, err = controller.Start(c.controllerConfig(c.controllerAddr)); err == nil {
			c.mu.Lock()
			c.ctrl = ctrl
			c.mu.Unlock()
			return nil
		}
		time.Sleep(20 * time.Millisecond)
	}
	return err
}

// WaitForBrokers waits until the controller reports n live brokers.
func (c *Cluster) WaitForBrokers(ctx context.Context, n int) error {
	cl := client.New(c.controllerAddr)
	defer cl.Close()
	for {
		md, err := cl.RefreshMetadata()
		if err == nil && len(md.Brokers) == n {
			return nil
		}
		select {
		case <-ctx.Done():
			return fmt.Errorf("waiting for %d brokers: %w", n, ctx.Err())
		case <-time.After(20 * time.Millisecond):
		}
	}
}

// Close stops everything.
func (c *Cluster) Close() {
	c.mu.Lock()
	bs := c.brokers
	c.brokers = map[int32]*broker.Broker{}
	c.mu.Unlock()
	var wg sync.WaitGroup
	for _, b := range bs {
		wg.Add(1)
		go func() { defer wg.Done(); b.Close() }()
	}
	wg.Wait()
	c.KillController()
}
