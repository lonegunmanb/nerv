package thalamus

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"sync"

	"github.com/lonegunmanb/nerv/internal/protocol"
	"github.com/lonegunmanb/nerv/internal/spi"
)

var (
	ErrSubscriberAlreadyRunning = errors.New("thalamus: subscriber already running")
	ErrCoalescerClosed          = errors.New("thalamus: coalescer closed")
)

const (
	virtualSensorPrefix    = "vs:"
	virtualSensorHashBytes = 8
)

var _ spi.CollectorHost = (*VirtualSensorCoalescer)(nil)

type virtualSensor struct {
	subscribers map[string]spi.EventSink
}

type VirtualSensorCoalescer struct {
	underlying spi.CollectorHost
	opSem      chan struct{}
	initOnce   sync.Once

	mu          sync.RWMutex
	closed      bool
	subscribers map[string]string
	sensors     map[string]*virtualSensor
}

func NewVirtualSensorCoalescer(underlying spi.CollectorHost) *VirtualSensorCoalescer {
	if isNilInterface(underlying) {
		underlying = nil
	}
	coalescer := &VirtualSensorCoalescer{underlying: underlying}
	coalescer.ensureInitialized()
	return coalescer
}

func (c *VirtualSensorCoalescer) Kind() string {
	if c == nil || isNilInterface(c.underlying) {
		return "thalamus:"
	}
	return "thalamus:" + c.underlying.Kind()
}

func (c *VirtualSensorCoalescer) Start(ctx context.Context, spec spi.CollectorSpec, sink spi.EventSink) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := spec.Validate(); err != nil {
		return err
	}
	if sink == nil {
		return errors.New("thalamus: event sink must not be nil")
	}
	c.ensureInitialized()
	sensorKey, err := canonicalSensorKey(spec)
	if err != nil {
		return err
	}
	canonicalConfig, err := canonicalConfigJSON(spec.ConfigJSON)
	if err != nil {
		return err
	}
	if err := c.acquireOp(ctx); err != nil {
		return err
	}
	defer c.releaseOp()

	if err := c.checkStartAdmission(spec.ID); err != nil {
		return err
	}
	c.mu.RLock()
	_, exists := c.sensors[sensorKey]
	c.mu.RUnlock()
	if exists {
		c.registerSubscriber(spec.ID, sensorKey, sink)
		return nil
	}
	c.registerSubscriber(spec.ID, sensorKey, sink)
	if err := c.startPhysical(ctx, spec, sensorKey, canonicalConfig); err != nil {
		c.rollbackSubscriber(spec.ID, sensorKey)
		return err
	}
	return nil
}

func (c *VirtualSensorCoalescer) checkStartAdmission(specID string) error {
	c.mu.RLock()
	defer c.mu.RUnlock()
	if c.closed {
		return ErrCoalescerClosed
	}
	if _, exists := c.subscribers[specID]; exists {
		return ErrSubscriberAlreadyRunning
	}
	return nil
}

func (c *VirtualSensorCoalescer) startPhysical(
	ctx context.Context,
	spec spi.CollectorSpec,
	sensorKey string,
	canonicalConfig []byte,
) error {
	if c.underlying == nil {
		return errors.New("thalamus: underlying collector host must not be nil")
	}
	virtualSpec := spec
	virtualSpec.ID = sensorKey
	virtualSpec.ConfigJSON = append([]byte(nil), canonicalConfig...)
	fanOut := func(fanCtx context.Context, ev protocol.EventEnvelope) error {
		return c.fanOut(fanCtx, sensorKey, ev)
	}
	return c.underlying.Start(ctx, virtualSpec, fanOut)
}

func (c *VirtualSensorCoalescer) registerSubscriber(specID, sensorKey string, sink spi.EventSink) {
	c.mu.Lock()
	defer c.mu.Unlock()
	sensor := c.sensors[sensorKey]
	if sensor == nil {
		sensor = &virtualSensor{subscribers: make(map[string]spi.EventSink)}
		c.sensors[sensorKey] = sensor
	}
	sensor.subscribers[specID] = sink
	c.subscribers[specID] = sensorKey
}

func (c *VirtualSensorCoalescer) rollbackSubscriber(specID, sensorKey string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if mappedKey, ok := c.subscribers[specID]; ok && mappedKey == sensorKey {
		delete(c.subscribers, specID)
	}
	sensor := c.sensors[sensorKey]
	if sensor == nil {
		return
	}
	delete(sensor.subscribers, specID)
	if len(sensor.subscribers) == 0 {
		delete(c.sensors, sensorKey)
	}
}

func (c *VirtualSensorCoalescer) Stop(ctx context.Context, collectorID string) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	c.ensureInitialized()
	if err := c.acquireOp(ctx); err != nil {
		return err
	}
	defer c.releaseOp()

	stopKey := c.removeSubscriber(collectorID)
	if stopKey == "" || c.underlying == nil {
		return nil
	}
	return c.underlying.Stop(ctx, stopKey)
}

func (c *VirtualSensorCoalescer) removeSubscriber(collectorID string) string {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return ""
	}
	sensorKey, ok := c.subscribers[collectorID]
	if !ok {
		return ""
	}
	delete(c.subscribers, collectorID)
	sensor := c.sensors[sensorKey]
	if sensor == nil {
		return ""
	}
	delete(sensor.subscribers, collectorID)
	if len(sensor.subscribers) > 0 {
		return ""
	}
	delete(c.sensors, sensorKey)
	return sensorKey
}

func (c *VirtualSensorCoalescer) fanOut(ctx context.Context, sensorKey string, ev protocol.EventEnvelope) error {
	if ctx == nil {
		ctx = context.Background()
	}
	sinks := c.snapshotSinks(sensorKey)
	var errs []error
	for _, sink := range sinks {
		if err := sink(ctx, ev); err != nil {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}

func (c *VirtualSensorCoalescer) snapshotSinks(sensorKey string) []spi.EventSink {
	c.mu.RLock()
	defer c.mu.RUnlock()
	if c.closed {
		return nil
	}
	sensor := c.sensors[sensorKey]
	if sensor == nil || len(sensor.subscribers) == 0 {
		return nil
	}
	ids := make([]string, 0, len(sensor.subscribers))
	for id := range sensor.subscribers {
		ids = append(ids, id)
	}
	slices.Sort(ids)
	sinks := make([]spi.EventSink, 0, len(ids))
	for _, id := range ids {
		sinks = append(sinks, sensor.subscribers[id])
	}
	return sinks
}

func (c *VirtualSensorCoalescer) Close(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	c.ensureInitialized()
	if err := c.acquireOp(ctx); err != nil {
		return err
	}
	defer c.releaseOp()

	keys, alreadyClosed := c.beginClose()
	if alreadyClosed || c.underlying == nil {
		return nil
	}
	var errs []error
	for _, key := range keys {
		if err := c.underlying.Stop(ctx, key); err != nil {
			errs = append(errs, err)
		}
	}
	if closer, ok := c.underlying.(interface{ Close(context.Context) error }); ok && !isNilInterface(closer) {
		if err := closer.Close(ctx); err != nil {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}

func (c *VirtualSensorCoalescer) beginClose() ([]string, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return nil, true
	}
	c.closed = true
	keys := make([]string, 0, len(c.sensors))
	for key := range c.sensors {
		keys = append(keys, key)
	}
	slices.Sort(keys)
	c.sensors = make(map[string]*virtualSensor)
	c.subscribers = make(map[string]string)
	return keys, false
}

func (c *VirtualSensorCoalescer) ensureInitialized() {
	c.initOnce.Do(func() {
		if c.opSem == nil {
			c.opSem = make(chan struct{}, 1)
		}
		if c.subscribers == nil {
			c.subscribers = make(map[string]string)
		}
		if c.sensors == nil {
			c.sensors = make(map[string]*virtualSensor)
		}
	})
}

func (c *VirtualSensorCoalescer) acquireOp(ctx context.Context) error {
	select {
	case c.opSem <- struct{}{}:
		if err := ctx.Err(); err != nil {
			<-c.opSem
			return err
		}
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (c *VirtualSensorCoalescer) releaseOp() {
	<-c.opSem
}

func canonicalSensorKey(spec spi.CollectorSpec) (string, error) {
	canonical, err := canonicalConfigJSON(spec.ConfigJSON)
	if err != nil {
		return "", err
	}
	hash := sha256.New()
	fields := []string{
		spec.Provider,
		spec.SignalType,
		string(spec.Execution),
		string(spec.Guarantee),
		strconv.FormatInt(int64(spec.PollInterval), 10),
		string(canonical),
	}
	var length [8]byte
	for _, field := range fields {
		binary.BigEndian.PutUint64(length[:], uint64(len(field)))
		_, _ = hash.Write(length[:])
		_, _ = hash.Write([]byte(field))
	}
	sum := hash.Sum(nil)
	return virtualSensorPrefix + hex.EncodeToString(sum[:virtualSensorHashBytes]), nil
}

func canonicalConfigJSON(raw []byte) ([]byte, error) {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 {
		return []byte("{}"), nil
	}
	decoder := json.NewDecoder(bytes.NewReader(trimmed))
	decoder.UseNumber()
	var value any
	if err := decoder.Decode(&value); err != nil {
		return nil, fmt.Errorf("thalamus: invalid collector config JSON: %w", err)
	}
	var trailing any
	if err := decoder.Decode(&trailing); !errors.Is(err, io.EOF) {
		if err == nil {
			return nil, errors.New("thalamus: collector config JSON must contain one value")
		}
		return nil, fmt.Errorf("thalamus: invalid trailing collector config JSON: %w", err)
	}
	canonical, err := json.Marshal(value)
	if err != nil {
		return nil, fmt.Errorf("thalamus: canonicalize collector config JSON: %w", err)
	}
	return canonical, nil
}

func isNilInterface(value any) bool {
	if value == nil {
		return true
	}
	reflected := reflect.ValueOf(value)
	switch reflected.Kind() {
	case reflect.Chan, reflect.Func, reflect.Interface, reflect.Map, reflect.Pointer, reflect.Slice:
		return reflected.IsNil()
	default:
		return false
	}
}

func trimBlank(value string) bool {
	return strings.TrimSpace(value) == ""
}
