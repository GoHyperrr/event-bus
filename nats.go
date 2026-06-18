package eventbus

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"math/rand"
	"reflect"
	"runtime"
	"strings"
	"sync"
	"time"

	"github.com/GoHyperrr/mdk"
	"github.com/google/uuid"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
)

const StateRunning = "RUNNING"

func topicKey(namespace, eventType string) string {
	if namespace == "" {
		return eventType
	}
	return namespace + "." + eventType
}

type natsSub struct {
	sub       *nats.Subscription
	namespace string
	eventType string
	handler   string
}

// NATSBus is a NATS-based event bus.
type NATSBus struct {
	conn   *nats.Conn
	ctx    context.Context
	cancel context.CancelFunc
	mu     sync.Mutex
	subs   []natsSub
}

// NewNATSBus creates a new NATSBus.
func NewNATSBus(url string) (*NATSBus, error) {
	nc, err := nats.Connect(url)
	if err != nil {
		return nil, fmt.Errorf("failed to connect to NATS: %w", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	return &NATSBus{
		conn:   nc,
		ctx:    ctx,
		cancel: cancel,
	}, nil
}

// SetContext sets the base context for event handlers and ties the bus lifecycle to it.
func (b *NATSBus) SetContext(ctx context.Context) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.cancel != nil {
		b.cancel()
	}
	b.ctx, b.cancel = context.WithCancel(ctx)
}

// Publish publishes an event to NATS.
func (b *NATSBus) Publish(ctx context.Context, event mdk.Event) error {
	if b.conn == nil {
		return fmt.Errorf("nats connection is nil")
	}
	if event.OccurredAt.IsZero() {
		event.OccurredAt = time.Now()
	}
	data, err := json.Marshal(event)
	if err != nil {
		return fmt.Errorf("failed to marshal event: %w", err)
	}
	subject := topicKey(event.Namespace, event.Type)
	return b.conn.Publish(subject, data)
}

// Subscribe subscribes to a topic.
func (b *NATSBus) Subscribe(namespace, eventType string, handler mdk.EventHandler) (func(), error) {
	if b.conn == nil {
		return nil, fmt.Errorf("nats connection is nil")
	}
	subject := topicKey(namespace, eventType)
	sub, err := b.conn.Subscribe(subject, func(m *nats.Msg) {
		var event mdk.Event
		if err := json.Unmarshal(m.Data, &event); err != nil {
			slog.Error("failed to unmarshal NATS event", "subject", subject, "error", err)
			return
		}
		
		b.mu.Lock()
		activeCtx := b.ctx
		b.mu.Unlock()
		
		defer func() {
			if r := recover(); r != nil {
				slog.Error("nats event handler panicked", "subject", subject, "id", event.ID, "panic", r)
			}
		}()

		if err := handler(activeCtx, event); err != nil {
			slog.Error("nats event handler failed", "subject", subject, "id", event.ID, "error", err)
		}
	})
	if err != nil {
		return nil, err
	}

	handlerName := runtime.FuncForPC(reflect.ValueOf(handler).Pointer()).Name()

	b.mu.Lock()
	b.subs = append(b.subs, natsSub{
		sub:       sub,
		namespace: namespace,
		eventType: eventType,
		handler:   handlerName,
	})
	b.mu.Unlock()

	unsubscribe := func() {
		_ = sub.Unsubscribe()
		b.mu.Lock()
		defer b.mu.Unlock()
		for i, s := range b.subs {
			if s.sub == sub {
				b.subs = append(b.subs[:i], b.subs[i+1:]...)
				break
			}
		}
	}

	return unsubscribe, nil
}

// Close closes the NATS event bus.
func (b *NATSBus) Close() error {
	b.mu.Lock()
	defer b.mu.Unlock()

	if b.cancel != nil {
		b.cancel()
		b.cancel = nil
	}

	for _, sub := range b.subs {
		_ = sub.sub.Unsubscribe()
	}
	b.subs = nil

	if b.conn != nil {
		b.conn.Close()
		b.conn = nil
	}
	return nil
}

// Subscribers returns all active subscriptions on this NATS event bus.
func (b *NATSBus) Subscribers() []mdk.SubscriptionInfo {
	b.mu.Lock()
	defer b.mu.Unlock()

	list := make([]mdk.SubscriptionInfo, len(b.subs))
	for i, s := range b.subs {
		list[i] = mdk.SubscriptionInfo{
			Namespace: s.namespace,
			Type:      s.eventType,
			Handler:   s.handler,
		}
	}
	return list
}

// Conn returns the underlying NATS connection.
func (b *NATSBus) Conn() *nats.Conn {
	return b.conn
}

// NATSLocker implements Locker using NATS JetStream KeyValue.
type NATSLocker struct {
	kv      jetstream.KeyValue
	ownerID string
}

type lockValue struct {
	Owner     string    `json:"owner"`
	ExpiresAt time.Time `json:"expires_at"`
}

// NewNATSLocker creates a new NATSLocker.
func NewNATSLocker(ctx context.Context, nc *nats.Conn, bucketName string) (*NATSLocker, error) {
	if nc == nil {
		return nil, fmt.Errorf("nats connection is nil")
	}
	js, err := jetstream.New(nc)
	if err != nil {
		return nil, fmt.Errorf("failed to get jetstream context: %w", err)
	}

	kv, err := js.CreateOrUpdateKeyValue(ctx, jetstream.KeyValueConfig{
		Bucket:      bucketName,
		Description: "Distributed locks",
		TTL:         10 * time.Minute, // Maximum safety TTL for any lock
	})
	if err != nil {
		return nil, fmt.Errorf("failed to create or update kv bucket: %w", err)
	}

	return &NATSLocker{
		kv:      kv,
		ownerID: "owner_" + uuid.New().String(),
	}, nil
}

func (l *NATSLocker) getOwner(ctx context.Context) string {
	if owner, ok := ctx.Value(mdk.LockOwnerKey).(string); ok && owner != "" {
		return owner
	}
	return l.ownerID
}

func (l *NATSLocker) Acquire(ctx context.Context, key string, ttl time.Duration, timeout time.Duration) (bool, error) {
	start := time.Now()
	lockKey := fmt.Sprintf("lock.%s", key)
	owner := l.getOwner(ctx)

	backoff := 10 * time.Millisecond

	for {
		if err := ctx.Err(); err != nil {
			return false, err
		}
		expiresAt := time.Now().Add(ttl)
		lv := lockValue{
			Owner:     owner,
			ExpiresAt: expiresAt,
		}
		valBytes, err := json.Marshal(lv)
		if err != nil {
			return false, err
		}

		// Use Put with Create revision check for atomicity
		_, err = l.kv.Create(ctx, lockKey, valBytes)
		if err == nil {
			return true, nil
		}
		// Only treat KeyExists as a lock conflict (i.e. retry). Return all other errors immediately.
		if !errors.Is(err, jetstream.ErrKeyExists) {
			return false, err
		}

		// Check if it's already locked and if it's expired
		entry, err := l.kv.Get(ctx, lockKey)
		if err == nil {
			var oldLv lockValue
			parseErr := json.Unmarshal(entry.Value(), &oldLv)
			expired := false
			if parseErr == nil {
				if time.Now().After(oldLv.ExpiresAt) {
					expired = true
				}
			} else {
				// Fallback to legacy string format if JSON unmarshal fails
				val := string(entry.Value())
				parts := strings.SplitN(val, ":", 2)
				if len(parts) == 2 {
					exp, legacyParseErr := time.Parse(time.RFC3339Nano, parts[1])
					if legacyParseErr == nil && time.Now().After(exp) {
						expired = true
					}
				}
			}

			if expired {
				// Atomic update to take the expired lock
				_, err = l.kv.Update(ctx, lockKey, valBytes, entry.Revision())
				if err == nil {
					return true, nil
				}
			}
		}

		if time.Since(start) >= timeout {
			return false, mdk.ErrLockAcquisitionTimeout
		}

		// Exponential backoff + jitter:
		// backoff starting at 10ms, doubling each retry up to maxBackoff 300ms.
		// jitter: +/- 10%
		jitter := time.Duration(rand.Intn(int(backoff)/5+1) - int(backoff)/10)
		sleepTime := backoff + jitter
		if sleepTime < 5*time.Millisecond {
			sleepTime = 5 * time.Millisecond
		}

		select {
		case <-ctx.Done():
			return false, ctx.Err()
		case <-time.After(sleepTime):
			backoff *= 2
			if backoff > 300*time.Millisecond {
				backoff = 300 * time.Millisecond
			}
		}
	}
}

func (l *NATSLocker) Release(ctx context.Context, key string) error {
	lockKey := fmt.Sprintf("lock.%s", key)
	owner := l.getOwner(ctx)

	entry, err := l.kv.Get(ctx, lockKey)
	if err != nil {
		if errors.Is(err, jetstream.ErrKeyNotFound) {
			return nil // Already released or expired
		}
		return err
	}

	var lv lockValue
	if err := json.Unmarshal(entry.Value(), &lv); err != nil {
		// Fallback to legacy string format if JSON unmarshal fails
		val := string(entry.Value())
		parts := strings.SplitN(val, ":", 2)
		if len(parts) > 0 && parts[0] == owner {
			_, _ = l.kv.Update(ctx, lockKey, []byte("released:"), entry.Revision())
			_ = l.kv.Delete(ctx, lockKey)
		}
		return nil
	}

	if lv.Owner == owner {
		// Update value to indicate it's released, using the revision check
		releasedVal, _ := json.Marshal(lockValue{Owner: "released"})
		_, err = l.kv.Update(ctx, lockKey, releasedVal, entry.Revision())
		if err != nil {
			// Revision mismatch: lock was already overwritten / re-acquired by someone else. Do nothing.
			return nil
		}
		// Soft-delete the lock
		_ = l.kv.Delete(ctx, lockKey)
	}

	return nil
}

func (l *NATSLocker) Close() error {
	return nil
}

// NATSStore implements StateStore using NATS JetStream KeyValue.
type NATSStore struct {
	kv jetstream.KeyValue
}

type natsWorkflowState struct {
	Input         []byte            `json:"input,omitempty"`
	Steps         map[string]string `json:"steps,omitempty"`
	Outputs       map[string][]byte `json:"outputs,omitempty"`
	OverallState  string            `json:"overall_state,omitempty"`
	EmittedEvents map[string]bool   `json:"emitted_events,omitempty"`
}

// NewNATSStore creates a new NATSStore.
func NewNATSStore(ctx context.Context, nc *nats.Conn, bucketName string) (*NATSStore, error) {
	if nc == nil {
		return nil, fmt.Errorf("nats connection is nil")
	}
	js, err := jetstream.New(nc)
	if err != nil {
		return nil, fmt.Errorf("failed to get jetstream context: %w", err)
	}

	// Create or update the bucket
	kv, err := js.CreateOrUpdateKeyValue(ctx, jetstream.KeyValueConfig{
		Bucket:      bucketName,
		Description: "Workflow execution states",
		TTL:         48 * time.Hour,
	})
	if err != nil {
		return nil, fmt.Errorf("failed to create or update kv bucket: %w", err)
	}

	return &NATSStore{kv: kv}, nil
}

func (s *NATSStore) SaveState(ctx context.Context, execID string, stepID string, state string) error {
	key := fmt.Sprintf("wf.%s", execID)
	for {
		entry, err := s.kv.Get(ctx, key)
		if err != nil {
			if errors.Is(err, jetstream.ErrKeyNotFound) {
				wfState := natsWorkflowState{Steps: make(map[string]string)}
				if stepID == "" {
					wfState.OverallState = state
				} else {
					wfState.Steps[stepID] = state
				}
				data, _ := json.Marshal(wfState)
				_, err = s.kv.Create(ctx, key, data)
				if err == nil || errors.Is(err, jetstream.ErrKeyExists) {
					if err == nil {
						return nil
					}
					continue
				}
				return err
			}
			return err
		}

		var wfState natsWorkflowState
		if err := json.Unmarshal(entry.Value(), &wfState); err != nil {
			return err
		}
		
		if stepID == "" {
			wfState.OverallState = state
		} else {
			if wfState.Steps == nil {
				wfState.Steps = make(map[string]string)
			}
			wfState.Steps[stepID] = state
		}
		
		data, _ := json.Marshal(wfState)
		_, err = s.kv.Update(ctx, key, data, entry.Revision())
		if err == nil {
			return nil
		}
		if errors.Is(err, jetstream.ErrKeyExists) || strings.Contains(err.Error(), "revision") || strings.Contains(err.Error(), "mismatch") {
			continue
		}
		return err
	}
}

func (s *NATSStore) GetState(ctx context.Context, execID string) (map[string]string, error) {
	key := fmt.Sprintf("wf.%s", execID)
	entry, err := s.kv.Get(ctx, key)
	if err != nil {
		if errors.Is(err, jetstream.ErrKeyNotFound) {
			return nil, fmt.Errorf("state not found for execution: %s", execID)
		}
		return nil, err
	}

	var wfState natsWorkflowState
	if err := json.Unmarshal(entry.Value(), &wfState); err != nil {
		return nil, err
	}
	return wfState.Steps, nil
}

func (s *NATSStore) InitializeExecution(ctx context.Context, execID string, input []byte) error {
	key := fmt.Sprintf("wf.%s", execID)
	wfState := natsWorkflowState{
		Input:        input,
		Steps:        make(map[string]string),
		OverallState: StateRunning,
	}
	data, _ := json.Marshal(wfState)
	_, err := s.kv.Create(ctx, key, data)
	return err
}

func (s *NATSStore) SaveInput(ctx context.Context, execID string, input []byte) error {
	key := fmt.Sprintf("wf.%s", execID)
	for {
		entry, err := s.kv.Get(ctx, key)
		if err != nil {
			if errors.Is(err, jetstream.ErrKeyNotFound) {
				wfState := natsWorkflowState{Input: input, Steps: make(map[string]string)}
				data, _ := json.Marshal(wfState)
				_, err = s.kv.Create(ctx, key, data)
				if err == nil || errors.Is(err, jetstream.ErrKeyExists) {
					if err == nil {
						return nil
					}
					continue
				}
				return err
			}
			return err
		}

		var wfState natsWorkflowState
		if err := json.Unmarshal(entry.Value(), &wfState); err != nil {
			return err
		}
		wfState.Input = input
		data, _ := json.Marshal(wfState)

		_, err = s.kv.Update(ctx, key, data, entry.Revision())
		if err == nil {
			return nil
		}
		if errors.Is(err, jetstream.ErrKeyExists) || strings.Contains(err.Error(), "revision") || strings.Contains(err.Error(), "mismatch") {
			continue
		}
		return err
	}
}

func (s *NATSStore) GetInput(ctx context.Context, execID string) ([]byte, error) {
	key := fmt.Sprintf("wf.%s", execID)
	entry, err := s.kv.Get(ctx, key)
	if err != nil {
		if errors.Is(err, jetstream.ErrKeyNotFound) {
			return nil, fmt.Errorf("input not found for execution: %s", execID)
		}
		return nil, err
	}

	var wfState natsWorkflowState
	if err := json.Unmarshal(entry.Value(), &wfState); err != nil {
		return nil, err
	}
	if wfState.Input == nil {
		return nil, fmt.Errorf("input not found for execution: %s", execID)
	}
	return wfState.Input, nil
}

func (s *NATSStore) SetTTL(ctx context.Context, execID string, ttl time.Duration) error {
	return nil
}

func (s *NATSStore) SaveStepOutput(ctx context.Context, execID string, stepID string, output []byte) error {
	key := fmt.Sprintf("wf.%s", execID)
	for {
		entry, err := s.kv.Get(ctx, key)
		if err != nil {
			return err
		}

		var wfState natsWorkflowState
		if err := json.Unmarshal(entry.Value(), &wfState); err != nil {
			return err
		}
		if wfState.Outputs == nil {
			wfState.Outputs = make(map[string][]byte)
		}
		wfState.Outputs[stepID] = output
		
		data, _ := json.Marshal(wfState)
		_, err = s.kv.Update(ctx, key, data, entry.Revision())
		if err == nil {
			return nil
		}
		if errors.Is(err, jetstream.ErrKeyExists) || strings.Contains(err.Error(), "revision") || strings.Contains(err.Error(), "mismatch") {
			continue
		}
		return err
	}
}

func (s *NATSStore) GetStepOutput(ctx context.Context, execID string, stepID string) ([]byte, error) {
	key := fmt.Sprintf("wf.%s", execID)
	entry, err := s.kv.Get(ctx, key)
	if err != nil {
		return nil, err
	}

	var wfState natsWorkflowState
	if err := json.Unmarshal(entry.Value(), &wfState); err != nil {
		return nil, err
	}
	if wfState.Outputs == nil {
		return nil, fmt.Errorf("step output not found for execution: %s", execID)
	}
	output, ok := wfState.Outputs[stepID]
	if !ok {
		return nil, fmt.Errorf("step output not found for step: %s in execution: %s", stepID, execID)
	}
	return output, nil
}

func (s *NATSStore) ListExecutions(ctx context.Context, state string) ([]string, error) {
	keys, err := s.kv.Keys(ctx)
	if err != nil {
		if errors.Is(err, jetstream.ErrNoKeysFound) {
			return nil, nil
		}
		return nil, err
	}

	var ids []string
	for _, key := range keys {
		if !strings.HasPrefix(key, "wf.") {
			continue
		}
		
		entry, err := s.kv.Get(ctx, key)
		if err != nil {
			continue
		}
		
		var wfState natsWorkflowState
		if err := json.Unmarshal(entry.Value(), &wfState); err == nil {
			if wfState.OverallState == state {
				ids = append(ids, strings.TrimPrefix(key, "wf."))
			}
		}
	}
	return ids, nil
}

func (s *NATSStore) RecordEventEmitted(ctx context.Context, execID string, eventType string) error {
	key := fmt.Sprintf("wf.%s", execID)
	for {
		entry, err := s.kv.Get(ctx, key)
		if err != nil {
			return err
		}

		var wfState natsWorkflowState
		if err := json.Unmarshal(entry.Value(), &wfState); err != nil {
			return err
		}
		if wfState.EmittedEvents == nil {
			wfState.EmittedEvents = make(map[string]bool)
		}
		wfState.EmittedEvents[eventType] = true
		
		data, _ := json.Marshal(wfState)
		_, err = s.kv.Update(ctx, key, data, entry.Revision())
		if err == nil {
			return nil
		}
		if errors.Is(err, jetstream.ErrKeyExists) || strings.Contains(err.Error(), "revision") || strings.Contains(err.Error(), "mismatch") {
			continue
		}
		return err
	}
}

func (s *NATSStore) IsEventEmitted(ctx context.Context, execID string, eventType string) (bool, error) {
	key := fmt.Sprintf("wf.%s", execID)
	entry, err := s.kv.Get(ctx, key)
	if err != nil {
		if errors.Is(err, jetstream.ErrKeyNotFound) {
			return false, nil
		}
		return false, err
	}

	var wfState natsWorkflowState
	if err := json.Unmarshal(entry.Value(), &wfState); err != nil {
		return false, err
	}
	if wfState.EmittedEvents == nil {
		return false, nil
	}
	return wfState.EmittedEvents[eventType], nil
}

type wrappedLocker struct {
	mdk.Locker
	nc *nats.Conn
}

func (w *wrappedLocker) Close() error {
	_ = w.Locker.Close()
	w.nc.Close()
	return nil
}

type wrappedStore struct {
	mdk.StateStore
	nc *nats.Conn
}

func (w *wrappedStore) Close() error {
	if closer, ok := w.StateStore.(interface{ Close() error }); ok {
		_ = closer.Close()
	}
	w.nc.Close()
	return nil
}

func init() {
	mdk.RegisterEventBusProvider("nats", func(url string) (mdk.EventBusCloser, error) {
		return NewNATSBus(url)
	})

	mdk.RegisterLocker("nats", func(url string, bucket string) (mdk.Locker, error) {
		nc, err := nats.Connect(url)
		if err != nil {
			return nil, err
		}
		locker, err := NewNATSLocker(context.Background(), nc, bucket)
		if err != nil {
			nc.Close()
			return nil, err
		}
		return &wrappedLocker{Locker: locker, nc: nc}, nil
	})

	mdk.RegisterStateStore("nats", func(url string, bucket string) (mdk.StateStore, error) {
		nc, err := nats.Connect(url)
		if err != nil {
			return nil, err
		}
		store, err := NewNATSStore(context.Background(), nc, bucket)
		if err != nil {
			nc.Close()
			return nil, err
		}
		return &wrappedStore{StateStore: store, nc: nc}, nil
	})
}
