/*
Copyright The Kubernetes Authors.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package consistencyhandler

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/go-logr/logr"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/sets"
	"k8s.io/client-go/tools/cache"
	"sigs.k8s.io/controller-runtime/pkg/cache/cacheapi"
)

// ErrInformerReset is returned by waiters when the informer they were waiting
// on was replaced. Callers must retry against the newly registered informer.
var ErrInformerReset = errors.New("consistency handler informer was replaced")

// shortcut: cacheapi.Informer has no stop notification, so waiters poll
// IsStopped at this interval. Upgrade to a stop notification if cacheapi gains
// one, or if this detection latency is too high. The timer only exists while a
// waiter is actually blocked.
const informerStopCheckInterval = 100 * time.Millisecond

// maxInformerRegistrationAttempts bounds retries when an informer is removed
// repeatedly while it is being registered. Without a bound, a stopped cache
// that keeps handing out stopped informers would spin forever.
const maxInformerRegistrationAttempts = 3

func NewHandler(log logr.Logger) *ConsistencyHandler {
	return &ConsistencyHandler{
		rvBroadCaster:                 &broadcaster{},
		pendingDeletesBroadcaster:     &broadcaster{},
		pendingDeletes:                make(map[types.NamespacedName]sets.Set[types.UID]),
		minimumRVs:                    make(map[types.NamespacedName]int64),
		preRegistrationMinimumRVs:     make(map[types.NamespacedName]int64),
		preRegistrationPendingDeletes: make(map[types.NamespacedName]sets.Set[types.UID]),
		initialObjectUIDs:             sets.Set[types.UID]{},
		log:                           log,
		triggerCleanup:                make(chan struct{}, 1),
	}
}

type ConsistencyHandler struct {
	rvBroadCaster *broadcaster
	observedRV    atomic.Int64

	pendingDeletesBroadcaster *broadcaster
	pendingDeletesLock        sync.RWMutex
	// pendingDeletes holds pending deletes. Must only be accessed when holding pendingDeletesLock
	pendingDeletes map[types.NamespacedName]sets.Set[types.UID]

	minimumRVsLock sync.RWMutex
	// minimumRVs stores the minimum RVs we must have seen before returning reads. Must only be
	// accessed when holding minimumRVsLock.
	minimumRVs map[types.NamespacedName]int64

	registerLock sync.RWMutex
	registered   bool
	informer     cacheapi.Informer

	// generation identifies the informer currently bound to this handler. It is
	// incremented whenever the old informer is replaced so waiters on the old
	// informer can stop waiting instead of blocking forever.
	generation atomic.Uint64
	// registering is true while a new informer is being registered. Pending
	// deletes added during this window are validated against the new informer's
	// initial list. It is guarded by pendingDeletesLock together with the
	// preRegistration fields below.
	registering atomic.Bool

	// The following fields are populated while a new informer is being
	// registered. They are guarded by the corresponding map's lock.
	// preRegistrationMinimumRVs are known to be covered by the new informer's
	// initial list, because they were recorded before we requested that list.
	preRegistrationMinimumRVs map[types.NamespacedName]int64
	// preRegistrationPendingDeletes are pending deletes that may be resolved by
	// the new informer's initial list. A delete is resolved if its UID is not
	// among initialObjectUIDs.
	preRegistrationPendingDeletes map[types.NamespacedName]sets.Set[types.UID]
	initialObjectUIDs             sets.Set[types.UID]

	log logr.Logger

	// triggerCleanup triggers the cleanup of pendingRVs that are smaller
	// than observedRV. It holds a one element buffered channel, because
	// having more than one queued cleanup doesn't make sense.
	triggerCleanup chan struct{}
}

func (h *ConsistencyHandler) Registered() bool {
	h.registerLock.RLock()
	defer h.registerLock.RUnlock()
	return h.registered
}

// Register registers the handler on informer. If the handler is already
// registered on informer, Register returns without doing anything.
func (h *ConsistencyHandler) Register(ctx context.Context, informer cacheapi.Informer) error {
	return h.ensureRegistered(ctx, func() (cacheapi.Informer, error) {
		return informer, nil
	}, informer)
}

// EnsureRegistered makes sure the handler is registered on an active informer.
// getInformer is only called if a (new) registration is necessary. It is
// invoked before the informer's initial list is requested, which allows
// treating all minimum RVs recorded before this point as observed by the
// informer's initial list once the handler has synced.
func (h *ConsistencyHandler) EnsureRegistered(ctx context.Context, getInformer func() (cacheapi.Informer, error)) error {
	return h.ensureRegistered(ctx, getInformer, nil)
}

func (h *ConsistencyHandler) ensureRegistered(
	ctx context.Context,
	getInformer func() (cacheapi.Informer, error),
	expectedInformer cacheapi.Informer,
) error {
	h.registerLock.Lock()
	defer h.registerLock.Unlock()

	for attempt := 0; ; attempt++ {
		if attempt == maxInformerRegistrationAttempts {
			return fmt.Errorf("failed to register consistency handler after %d attempts", attempt)
		}
		if h.registered && h.informer != nil && !h.informer.IsStopped() &&
			(expectedInformer == nil || h.informer == expectedInformer) {
			return nil
		}
		if err := ctx.Err(); err != nil {
			return err
		}

		h.beginInformerGenerationLocked()

		informer, err := getInformer()
		if err != nil {
			return err
		}
		// The cache can hand out an informer that was removed concurrently.
		// Do not retry in a tight loop here: a stopped cache may keep returning
		// stopped informers indefinitely.
		if informer.IsStopped() {
			return fmt.Errorf("failed to get a running informer: %w", ErrInformerReset)
		}

		registration, err := informer.AddEventHandler(&generationEventHandler{
			handler:    h,
			generation: h.generation.Load(),
		})
		if err != nil {
			if informer.IsStopped() {
				return fmt.Errorf("failed to add consistency handler to stopped informer: %w", ErrInformerReset)
			}
			return fmt.Errorf("failed to add consistency handler to informer: %w", err)
		}

		h.informer = informer
		if err := h.waitForHandlerSyncLocked(ctx, registration); err != nil {
			return err
		}
		h.finishInformerGenerationLocked()

		if !informer.IsStopped() {
			return nil
		}
	}
}

func (h *ConsistencyHandler) beginInformerGenerationLocked() {
	h.registered = false
	h.informer = nil
	h.generation.Add(1)

	// Wake waiters on the previous informer. Their generation check turns
	// this into an explicit ErrInformerReset instead of a permanent wait.
	h.rvBroadCaster.broadcast()
	h.pendingDeletesBroadcaster.broadcast()

	h.minimumRVsLock.Lock()
	h.preRegistrationMinimumRVs = maps.Clone(h.minimumRVs)
	h.minimumRVsLock.Unlock()

	h.pendingDeletesLock.Lock()
	h.preRegistrationPendingDeletes = make(map[types.NamespacedName]sets.Set[types.UID], len(h.pendingDeletes))
	for key, uids := range h.pendingDeletes {
		h.preRegistrationPendingDeletes[key] = uids.Clone()
	}
	h.initialObjectUIDs = sets.Set[types.UID]{}
	h.registering.Store(true)
	h.pendingDeletesLock.Unlock()
}

func (h *ConsistencyHandler) finishInformerGenerationLocked() {
	h.minimumRVsLock.Lock()
	var rvFloor int64
	for key, rv := range h.preRegistrationMinimumRVs {
		if rv > rvFloor {
			rvFloor = rv
		}
		// The new informer's list was requested after these RVs were
		// recorded, so they are covered even if no object event arrives.
		if current, ok := h.minimumRVs[key]; ok && current <= rv {
			delete(h.minimumRVs, key)
		}
	}
	h.raiseObservedRV(rvFloor)
	h.preRegistrationMinimumRVs = make(map[types.NamespacedName]int64)
	h.minimumRVsLock.Unlock()
	h.rvBroadCaster.broadcast()

	h.pendingDeletesLock.Lock()
	for key, uids := range h.preRegistrationPendingDeletes {
		for uid := range uids {
			// If the object is in the informer's initial list it may still be
			// terminating, so the pending delete must remain. If it is absent,
			// the delete completed before the list snapshot.
			if !h.initialObjectUIDs.Has(uid) {
				h.removePendingDeleteLocked(key, uid)
			}
		}
	}
	h.preRegistrationPendingDeletes = make(map[types.NamespacedName]sets.Set[types.UID])
	h.initialObjectUIDs = sets.Set[types.UID]{}
	h.registering.Store(false)
	h.pendingDeletesLock.Unlock()
	h.pendingDeletesBroadcaster.broadcast()
}

func (h *ConsistencyHandler) waitForHandlerSyncLocked(ctx context.Context, registration cache.ResourceEventHandlerRegistration) error {
	select {
	case <-registration.HasSyncedChecker().Done():
		h.registered = true
		return nil
	case <-ctx.Done():
		return fmt.Errorf("failed waiting for consistency handler to sync: %w", ctx.Err())
	}
}

func (h *ConsistencyHandler) SetMinimumRV(key types.NamespacedName, rv int64) {
	h.minimumRVsLock.Lock()
	defer h.minimumRVsLock.Unlock()
	if rv > h.minimumRVs[key] && rv > h.observedRV.Load() {
		h.minimumRVs[key] = rv
	}
}

func (h *ConsistencyHandler) getMinimumRVForKey(key types.NamespacedName) int64 {
	h.minimumRVsLock.RLock()
	defer h.minimumRVsLock.RUnlock()
	return h.minimumRVs[key]
}

func (h *ConsistencyHandler) getMinimumRVForGVK() int64 {
	h.minimumRVsLock.RLock()
	defer h.minimumRVsLock.RUnlock()
	var maxRV int64
	for _, rv := range h.minimumRVs {
		if rv > maxRV {
			maxRV = rv
		}
	}
	return maxRV
}

func (h *ConsistencyHandler) cleanupMinimumRVs() {
	h.minimumRVsLock.Lock()
	defer h.minimumRVsLock.Unlock()
	for key, rv := range h.minimumRVs {
		if rv <= h.observedRV.Load() {
			delete(h.minimumRVs, key)
		}
	}
}

func (h *ConsistencyHandler) AddPendingDelete(key types.NamespacedName, uid types.UID) {
	h.pendingDeletesLock.Lock()
	defer h.pendingDeletesLock.Unlock()

	if h.pendingDeletes[key] == nil {
		h.pendingDeletes[key] = sets.New(uid)
	} else {
		h.pendingDeletes[key].Insert(uid)
	}

	if h.registering.Load() {
		if h.preRegistrationPendingDeletes[key] == nil {
			h.preRegistrationPendingDeletes[key] = sets.New(uid)
			return
		}
		h.preRegistrationPendingDeletes[key].Insert(uid)
	}
}

func (h *ConsistencyHandler) RemovePendingDelete(key types.NamespacedName, uid types.UID) {
	h.pendingDeletesLock.Lock()
	defer h.pendingDeletesLock.Unlock()

	h.removePendingDeleteLocked(key, uid)
}

func (h *ConsistencyHandler) removePendingDeleteLocked(key types.NamespacedName, uid types.UID) {
	if h.pendingDeletes[key] != nil {
		h.pendingDeletes[key].Delete(uid)
		if len(h.pendingDeletes[key]) == 0 {
			delete(h.pendingDeletes, key)
		}
		h.pendingDeletesBroadcaster.broadcast()
	}
	if uids := h.preRegistrationPendingDeletes[key]; uids != nil {
		uids.Delete(uid)
		if len(uids) == 0 {
			delete(h.preRegistrationPendingDeletes, key)
		}
	}
}

func (h *ConsistencyHandler) WaitForList(ctx context.Context) error {
	generation := h.generation.Load()

	// snapshot deletes before waiting for the RV so we don't end up including
	// deletes that came in while we waited.
	h.pendingDeletesLock.RLock()
	pendingDeletes := sets.Set[types.UID]{}
	for _, uids := range h.pendingDeletes {
		maps.Copy(pendingDeletes, uids)
	}
	h.pendingDeletesLock.RUnlock()

	if err := h.waitForRV(ctx, generation, h.getMinimumRVForGVK()); err != nil {
		return err
	}

	return h.waitDeletes(ctx, generation, pendingDeletes)
}

func (h *ConsistencyHandler) WaitForGet(ctx context.Context, key types.NamespacedName) error {
	generation := h.generation.Load()

	// snapshot deletes before waiting for the RV so we don't end up including
	// deletes that came in while we waited.
	h.pendingDeletesLock.RLock()
	pendingDeletes := maps.Clone(h.pendingDeletes[key])
	h.pendingDeletesLock.RUnlock()

	if err := h.waitForRV(ctx, generation, h.getMinimumRVForKey(key)); err != nil {
		return err
	}

	return h.waitDeletes(ctx, generation, pendingDeletes)
}

func (h *ConsistencyHandler) waitDeletes(ctx context.Context, generation uint64, uids sets.Set[types.UID]) error {
	if len(uids) == 0 {
		return h.checkGeneration(generation)
	}

	var stopCheck *time.Ticker
	defer func() {
		if stopCheck != nil {
			stopCheck.Stop()
		}
	}()

	for {
		if err := h.checkGeneration(generation); err != nil {
			return err
		}

		// must store the chan before checking the deletes to guarantee that even if the deletes
		// get  updated after our check and before the select, we still get an event.
		updatedChan := h.pendingDeletesBroadcaster.getWaitChan()
		done := h.allDeleted(uids)
		if done {
			return h.checkGeneration(generation)
		}
		if stopCheck == nil {
			stopCheck = time.NewTicker(informerStopCheckInterval)
		}

		select {
		case <-updatedChan:
			continue
		case <-stopCheck.C:
			if h.currentInformerStopped() {
				return ErrInformerReset
			}
		case <-ctx.Done():
			return fmt.Errorf("failed waiting to observe deletes for uids %v: %w", sets.List(uids), ctx.Err())
		}
	}
}

func (h *ConsistencyHandler) allDeleted(uids sets.Set[types.UID]) bool {
	h.pendingDeletesLock.RLock()
	defer h.pendingDeletesLock.RUnlock()

	for wantDeleted := range uids {
		for _, notDeletedUIDs := range h.pendingDeletes {
			if notDeletedUIDs.Has(wantDeleted) {
				return false
			}
		}
	}

	return true
}

func (h *ConsistencyHandler) observeDeletion(generation uint64, obj cacheapi.Object) {
	key := types.NamespacedName{Namespace: obj.GetNamespace(), Name: obj.GetName()}
	uid := obj.GetUID()

	// Checking the generation again under the lock prevents an event from the
	// replaced informer from deleting a pending delete of the current generation.
	h.pendingDeletesLock.Lock()
	defer h.pendingDeletesLock.Unlock()
	if h.checkGeneration(generation) != nil {
		return
	}
	h.removePendingDeleteLocked(key, uid)
}

func (h *ConsistencyHandler) checkGeneration(generation uint64) error {
	if h.generation.Load() != generation {
		return ErrInformerReset
	}
	return nil
}

func (h *ConsistencyHandler) currentInformerStopped() bool {
	h.registerLock.RLock()
	defer h.registerLock.RUnlock()
	return h.informer != nil && h.informer.IsStopped()
}

func (h *ConsistencyHandler) waitForRV(ctx context.Context, generation uint64, rv int64) error {
	var stopCheck *time.Ticker
	defer func() {
		if stopCheck != nil {
			stopCheck.Stop()
		}
	}()

	for {
		if err := h.checkGeneration(generation); err != nil {
			return err
		}

		// must store the chan before checking the RV to guarantee that even if the RV
		// gets updated after our check and before the select, we still get an event.
		updatedChan := h.rvBroadCaster.getWaitChan()
		if h.observedRV.Load() >= rv {
			return h.checkGeneration(generation)
		}
		if stopCheck == nil {
			stopCheck = time.NewTicker(informerStopCheckInterval)
		}

		select {
		case <-updatedChan:
			continue
		case <-stopCheck.C:
			if h.currentInformerStopped() {
				return ErrInformerReset
			}
		case <-ctx.Done():
			return fmt.Errorf("failed waiting to observe resource version %d: %w", rv, ctx.Err())
		}
	}
}

func (h *ConsistencyHandler) observeResourceVersion(rv string) {
	// This is intentionally not generation-bound. A late event from a replaced
	// informer was received before the replacement informer's LIST was requested.
	// Its resourceVersion was therefore assigned before that snapshot, and etcd
	// resource versions are monotonically increasing, so the snapshot is at least
	// as new as this event. Advancing observedRV with it cannot make a new
	// generation waiter observe a stale cache.
	parsed, err := strconv.ParseInt(rv, 10, 64)
	if err != nil {
		h.log.Error(err, "Failed to parse resource version as int64", "resourceVersion", rv)
		return
	}

	if !h.raiseObservedRV(parsed) {
		return
	}

	h.rvBroadCaster.broadcast()

	select {
	case h.triggerCleanup <- struct{}{}:
		h.cleanupMinimumRVs()
		<-h.triggerCleanup
	default:
	}
}

func (h *ConsistencyHandler) raiseObservedRV(rv int64) bool {
	for {
		current := h.observedRV.Load()
		if rv <= current {
			return false
		}

		if h.observedRV.CompareAndSwap(current, rv) {
			return true
		}
	}
}

type generationEventHandler struct {
	handler    *ConsistencyHandler
	generation uint64
}

var _ cache.ResourceEventHandler = &generationEventHandler{}

func (e *generationEventHandler) OnAdd(obj any, isInInitialList bool) {
	e.handler.onAdd(e.generation, obj, isInInitialList)
}

func (e *generationEventHandler) OnUpdate(oldObj, newObj any) {
	e.handler.onUpdate(e.generation, oldObj, newObj)
}

func (e *generationEventHandler) OnDelete(obj any) {
	e.handler.onDelete(e.generation, obj)
}

func (h *ConsistencyHandler) OnAdd(raw any, isInInitialList bool) {
	h.onAdd(h.generation.Load(), raw, isInInitialList)
}

func (h *ConsistencyHandler) onAdd(generation uint64, raw any, isInInitialList bool) {
	if h.checkGeneration(generation) != nil {
		return
	}

	obj, ok := raw.(cacheapi.Object)
	if !ok {
		h.log.Error(nil, "OnAdd received object that is not a cacheapi.Object", "object", raw)
		return
	}

	if isInInitialList {
		if uid := obj.GetUID(); uid != "" {
			h.recordInitialObjectUID(generation, uid)
		}
	}

	go func() {
		if h.checkGeneration(generation) != nil {
			return
		}
		h.observeResourceVersion(obj.GetResourceVersion())
	}()
}

func (h *ConsistencyHandler) recordInitialObjectUID(generation uint64, uid types.UID) {
	h.pendingDeletesLock.Lock()
	defer h.pendingDeletesLock.Unlock()
	// The generation must be checked under the same lock that protects
	// initialObjectUIDs. Otherwise a reset can clear the set and this delayed
	// old-generation event can insert a UID that never existed in the new
	// informer's initial list.
	if h.checkGeneration(generation) != nil {
		return
	}
	h.initialObjectUIDs.Insert(uid)
}

func (h *ConsistencyHandler) OnUpdate(oldObj, newObj any) {
	h.onUpdate(h.generation.Load(), oldObj, newObj)
}

func (h *ConsistencyHandler) onUpdate(generation uint64, _, newObj any) {
	if h.checkGeneration(generation) != nil {
		return
	}

	obj, ok := newObj.(cacheapi.Object)
	if !ok {
		h.log.Error(nil, "OnUpdate received object that is not a cacheapi.Object", "object", newObj)
		return
	}

	go func() {
		if h.checkGeneration(generation) != nil {
			return
		}
		h.observeResourceVersion(obj.GetResourceVersion())
	}()
}

func (h *ConsistencyHandler) OnDelete(raw any) {
	h.onDelete(h.generation.Load(), raw)
}

func (h *ConsistencyHandler) onDelete(generation uint64, raw any) {
	if h.checkGeneration(generation) != nil {
		return
	}

	var obj cacheapi.Object
	switch t := raw.(type) {
	case cacheapi.Object:
		obj = t
	case cache.DeletedFinalStateUnknown:
		obj = t.Obj.(cacheapi.Object)
	default:
		h.log.Error(nil, "OnDelete received object that is not a cacheapi.Object or toolscache.DeletedFinalStateUnknown", "object", raw)
		return
	}

	go func() {
		if h.checkGeneration(generation) != nil {
			return
		}
		h.observeResourceVersion(obj.GetResourceVersion())
	}()
	go func() {
		if h.checkGeneration(generation) != nil {
			return
		}
		h.observeDeletion(generation, obj)
	}()
}

// broadcaster wakes arbitrarily many waiters on broadcast().
type broadcaster struct {
	lock sync.Mutex
	ch   chan struct{}
}

func (b *broadcaster) broadcast() {
	b.lock.Lock()
	defer b.lock.Unlock()
	// Lazily create the channel in getWaitChan to avoid creating a channel per event.
	if b.ch != nil {
		close(b.ch)
		b.ch = nil
	}
}

func (b *broadcaster) getWaitChan() <-chan struct{} {
	b.lock.Lock()
	defer b.lock.Unlock()

	if b.ch == nil {
		b.ch = make(chan struct{})
	}

	return b.ch
}
