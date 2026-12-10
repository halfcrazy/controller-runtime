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
	"sync"
	"testing"
	"testing/synctest"
	"time"

	. "github.com/onsi/gomega"

	"github.com/go-logr/logr"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/types"
	toolscache "k8s.io/client-go/tools/cache"

	"sigs.k8s.io/controller-runtime/pkg/cache/cacheapi"
)

func configMap(key types.NamespacedName, uid types.UID, rv string) *corev1.ConfigMap {
	return &corev1.ConfigMap{
		Namespace:       key.Namespace,
		Name:            key.Name,
		UID:             uid,
		ResourceVersion: rv}
}

func TestWaitForGetWaitsForMinRV(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		g := NewWithT(t)
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()

		h := NewHandler(logr.Discard())
		key := types.NamespacedName{Namespace: "default", Name: "foo"}

		h.SetMinimumRV(key, 10)
		result := make(chan error, 1)
		go func() { result <- h.WaitForGet(ctx, key) }()

		synctest.Wait()
		g.Expect(result).NotTo(Receive())

		h.OnAdd(configMap(key, "uid-1", "9"), false)
		synctest.Wait()
		g.Expect(result).NotTo(Receive())

		h.OnAdd(configMap(key, "uid-1", "10"), false)
		synctest.Wait()
		g.Expect(result).To(Receive(BeNil()))
	})
}

func TestWaitForGetReturnsContextErrorIfMinRVIsNeverObserved(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		g := NewWithT(t)
		ctx, cancel := context.WithCancel(t.Context())

		h := NewHandler(logr.Discard())
		key := types.NamespacedName{Namespace: "default", Name: "foo"}

		h.SetMinimumRV(key, 10)
		result := make(chan error, 1)
		go func() { result <- h.WaitForGet(ctx, key) }()

		synctest.Wait()
		g.Expect(result).NotTo(Receive())

		cancel()
		synctest.Wait()
		g.Expect(result).To(Receive(MatchError(context.Canceled)))
	})
}

func TestWaitForGetWaitsForPendingDeletesOfItsKeyOnly(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		g := NewWithT(t)
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()

		h := NewHandler(logr.Discard())
		key := types.NamespacedName{Namespace: "default", Name: "foo"}
		otherKey := types.NamespacedName{Namespace: "default", Name: "bar"}

		h.AddPendingDelete(key, "uid-1")
		h.AddPendingDelete(key, "uid-2")
		h.AddPendingDelete(otherKey, "uid-3")

		result := make(chan error, 1)
		go func() { result <- h.WaitForGet(ctx, key) }()
		synctest.Wait()

		g.Expect(result).NotTo(Receive())

		h.OnDelete(configMap(key, "uid-1", "10"))
		synctest.Wait()
		g.Expect(result).NotTo(Receive())

		h.OnDelete(configMap(key, "uid-2", "11"))
		synctest.Wait()
		g.Expect(result).To(Receive(BeNil()))
	})
}

func TestWaitForGetDoesNotWaitForPendingDeletesAddedAfterItWasCalled(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		g := NewWithT(t)
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()

		h := NewHandler(logr.Discard())
		key := types.NamespacedName{Namespace: "default", Name: "foo"}

		h.AddPendingDelete(key, "uid-1")

		result := make(chan error, 1)
		go func() { result <- h.WaitForGet(ctx, key) }()
		synctest.Wait()

		g.Expect(result).NotTo(Receive())

		h.AddPendingDelete(key, "uid-2")
		h.OnDelete(configMap(key, "uid-1", "10"))
		synctest.Wait()
		g.Expect(result).To(Receive(BeNil()))
	})
}

func TestWaitForListWaitsForMinRV(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		g := NewWithT(t)
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()

		h := NewHandler(logr.Discard())
		key := types.NamespacedName{Namespace: "default", Name: "foo"}

		h.SetMinimumRV(key, 10)
		result := make(chan error, 1)
		go func() { result <- h.WaitForList(ctx) }()
		synctest.Wait()

		g.Expect(result).NotTo(Receive())

		h.OnAdd(configMap(key, "uid-1", "9"), false)
		synctest.Wait()
		g.Expect(result).NotTo(Receive())

		h.OnAdd(configMap(key, "uid-1", "10"), false)
		synctest.Wait()
		g.Expect(result).To(Receive(BeNil()))
	})
}

func TestWaitForListReturnsContextErrorIfMinRVIsNeverObserved(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		g := NewWithT(t)
		ctx, cancel := context.WithCancel(t.Context())

		h := NewHandler(logr.Discard())
		key := types.NamespacedName{Namespace: "default", Name: "foo"}

		h.SetMinimumRV(key, 10)
		result := make(chan error, 1)
		go func() { result <- h.WaitForList(ctx) }()
		synctest.Wait()

		g.Expect(result).NotTo(Receive())

		cancel()
		synctest.Wait()
		g.Expect(result).To(Receive(MatchError(context.Canceled)))
	})
}

func TestWaitForListWaitsForPendingDeletesOfAllKeys(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		g := NewWithT(t)
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()

		h := NewHandler(logr.Discard())
		key := types.NamespacedName{Namespace: "default", Name: "foo"}
		otherKey := types.NamespacedName{Namespace: "other", Name: "bar"}

		h.AddPendingDelete(key, "uid-1")
		h.AddPendingDelete(otherKey, "uid-2")

		result := make(chan error, 1)
		go func() { result <- h.WaitForList(ctx) }()

		synctest.Wait()
		g.Expect(result).NotTo(Receive())

		h.OnDelete(configMap(key, "uid-1", "10"))
		synctest.Wait()
		g.Expect(result).NotTo(Receive())

		h.OnDelete(configMap(otherKey, "uid-2", "11"))
		synctest.Wait()
		g.Expect(result).To(Receive(BeNil()))
	})
}

func TestWaitForListDoesNotWaitForPendingDeletesAddedAfterItWasCalled(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		g := NewWithT(t)
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()

		h := NewHandler(logr.Discard())
		key := types.NamespacedName{Namespace: "default", Name: "foo"}
		otherKey := types.NamespacedName{Namespace: "other", Name: "bar"}

		h.AddPendingDelete(key, "uid-1")

		result := make(chan error, 1)
		go func() { result <- h.WaitForList(ctx) }()
		synctest.Wait()

		g.Expect(result).NotTo(Receive())

		h.AddPendingDelete(otherKey, "uid-2")
		h.OnDelete(configMap(key, "uid-1", "10"))
		synctest.Wait()
		g.Expect(result).To(Receive(BeNil()))
	})
}

func TestWaitForListIsUnblockedByRemovePendingDelete(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		g := NewWithT(t)
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()

		h := NewHandler(logr.Discard())
		key := types.NamespacedName{Namespace: "default", Name: "foo"}

		h.AddPendingDelete(key, "uid-1")

		result := make(chan error, 1)
		go func() { result <- h.WaitForList(ctx) }()

		synctest.Wait()
		g.Expect(result).NotTo(Receive())

		h.RemovePendingDelete(key, "uid-1")
		synctest.Wait()
		g.Expect(result).To(Receive(BeNil()))
	})
}

func TestWaitForGetIsUnblockedByRemovePendingDelete(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		g := NewWithT(t)
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()

		h := NewHandler(logr.Discard())
		key := types.NamespacedName{Namespace: "default", Name: "foo"}

		h.AddPendingDelete(key, "uid-1")

		result := make(chan error, 1)
		go func() { result <- h.WaitForGet(ctx, key) }()

		synctest.Wait()
		g.Expect(result).NotTo(Receive())

		h.RemovePendingDelete(key, "uid-1")
		synctest.Wait()
		g.Expect(result).To(Receive(BeNil()))
	})
}

func TestRegisterOnNewInformerWakesOldWaitersAndPromotesState(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		g := NewWithT(t)
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()

		key := types.NamespacedName{Namespace: "default", Name: "foo"}
		h := NewHandler(logr.Discard())
		oldInformer := newTestInformer()
		g.Expect(h.Register(ctx, oldInformer)).To(Succeed())

		h.SetMinimumRV(key, 10)
		h.AddPendingDelete(key, "uid-1")

		getResult := make(chan error, 1)
		go func() { getResult <- h.WaitForGet(ctx, key) }()
		listResult := make(chan error, 1)
		go func() { listResult <- h.WaitForList(ctx) }()
		synctest.Wait()
		g.Expect(getResult).NotTo(Receive())
		g.Expect(listResult).NotTo(Receive())

		oldInformer.stopNow()
		newInformer := newTestInformer()
		g.Expect(h.Register(ctx, newInformer)).To(Succeed())
		synctest.Wait()

		g.Expect(getResult).To(Receive(MatchError(ErrInformerReset)))
		g.Expect(listResult).To(Receive(MatchError(ErrInformerReset)))
		g.Expect(newInformer.numHandlers()).To(Equal(1))

		// The new informer's initial list was requested after the minimum RV
		// was recorded and is empty, but the RV is still covered.
		g.Expect(h.WaitForGet(ctx, key)).To(Succeed())
		g.Expect(h.WaitForList(ctx)).To(Succeed())
	})
}

func TestRegisterOnNewInformerReplaysInitialListAndKeepsPendingDelete(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		g := NewWithT(t)
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()

		key := types.NamespacedName{Namespace: "default", Name: "foo"}
		h := NewHandler(logr.Discard())
		oldInformer := newTestInformer()
		g.Expect(h.Register(ctx, oldInformer)).To(Succeed())
		h.AddPendingDelete(key, "uid-1")

		oldInformer.stopNow()
		newInformer := newTestInformer()
		newInformer.syncImmediately = false
		newInformer.initialObjects = []cacheapi.Object{configMap(key, "uid-1", "1")}
		registerResult := make(chan error, 1)
		go func() { registerResult <- h.Register(ctx, newInformer) }()

		synctest.Wait()
		g.Expect(newInformer.numHandlers()).To(Equal(1))

		newInformer.sync()
		synctest.Wait()
		g.Expect(registerResult).To(Receive(BeNil()))

		waitCtx, waitCancel := context.WithTimeout(ctx, time.Second)
		defer waitCancel()
		result := make(chan error, 1)
		go func() { result <- h.WaitForGet(waitCtx, key) }()
		synctest.Wait()
		g.Expect(result).NotTo(Receive(), "pending delete was resolved although the object was in the initial list")

		newInformer.dispatchDelete(configMap(key, "uid-1", "2"))
		synctest.Wait()
		g.Expect(result).To(Receive(BeNil()))
	})
}

func TestRegisterReplacesActiveInformer(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		g := NewWithT(t)
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()

		key := types.NamespacedName{Namespace: "default", Name: "foo"}
		h := NewHandler(logr.Discard())
		oldInformer := newTestInformer()
		g.Expect(h.Register(ctx, oldInformer)).To(Succeed())

		newInformer := newTestInformer()
		g.Expect(h.Register(ctx, newInformer)).To(Succeed())
		g.Expect(newInformer.numHandlers()).To(Equal(1))

		h.SetMinimumRV(key, 10)
		result := make(chan error, 1)
		go func() { result <- h.WaitForGet(ctx, key) }()
		synctest.Wait()
		g.Expect(result).NotTo(Receive())

		newInformer.dispatchAdd(configMap(key, "uid-1", "10"), false)
		synctest.Wait()
		g.Expect(result).To(Receive(BeNil()))

		// Events from the replaced informer must not advance the current generation.
		oldInformer.dispatchAdd(configMap(key, "uid-1", "20"), false)
		synctest.Wait()
		g.Expect(h.observedRV.Load()).To(Equal(int64(10)))
	})
}

func TestMinimumRVSetDuringRegistrationWaitsForInformerEvent(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		g := NewWithT(t)
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()

		key := types.NamespacedName{Namespace: "default", Name: "foo"}
		h := NewHandler(logr.Discard())
		oldInformer := newTestInformer()
		g.Expect(h.Register(ctx, oldInformer)).To(Succeed())
		oldInformer.stopNow()

		newInformer := newTestInformer()
		getInformerStarted := make(chan struct{})
		releaseGetInformer := make(chan struct{})
		registerResult := make(chan error, 1)
		go func() {
			registerResult <- h.EnsureRegistered(ctx, func() (cacheapi.Informer, error) {
				close(getInformerStarted)
				<-releaseGetInformer
				return newInformer, nil
			})
		}()

		<-getInformerStarted
		// This write completes while the new informer's initial list is in
		// flight, so it is not covered by that list and must wait for an event.
		h.SetMinimumRV(key, 10)
		close(releaseGetInformer)
		synctest.Wait()
		g.Expect(registerResult).To(Receive(BeNil()))

		waitCtx, waitCancel := context.WithTimeout(ctx, time.Second)
		defer waitCancel()
		result := make(chan error, 1)
		go func() { result <- h.WaitForGet(waitCtx, key) }()
		synctest.Wait()
		g.Expect(result).NotTo(Receive())

		newInformer.dispatchAdd(configMap(key, "uid-1", "10"), false)
		synctest.Wait()
		g.Expect(result).To(Receive(BeNil()))
	})
}

func TestPendingDeleteAddedDuringRegistrationIsResolvedByInitialList(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		g := NewWithT(t)
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()

		key := types.NamespacedName{Namespace: "default", Name: "foo"}
		h := NewHandler(logr.Discard())
		oldInformer := newTestInformer()
		g.Expect(h.Register(ctx, oldInformer)).To(Succeed())
		oldInformer.stopNow()

		newInformer := newTestInformer()
		newInformer.syncImmediately = false
		registerResult := make(chan error, 1)
		go func() { registerResult <- h.Register(ctx, newInformer) }()

		synctest.Wait()
		g.Expect(newInformer.numHandlers()).To(Equal(1))

		// A delete that was already in flight when the informer was replaced
		// registers its pending delete during registration.
		h.AddPendingDelete(key, "uid-1")
		newInformer.sync()
		synctest.Wait()
		g.Expect(registerResult).To(Receive(BeNil()))

		g.Expect(h.WaitForGet(ctx, key)).To(Succeed())
	})
}

func TestOldGenerationInitialAddCannotPopulateNewInitialUIDs(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		g := NewWithT(t)
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()

		key := types.NamespacedName{Namespace: "default", Name: "foo"}
		h := NewHandler(logr.Discard())
		oldInformer := newTestInformer()
		g.Expect(h.Register(ctx, oldInformer)).To(Succeed())
		h.AddPendingDelete(key, "uid-1")

		// Block after onAdd's initial generation check, before it records the UID.
		obj := &blockingUIDObject{
			uid:     "uid-1",
			entered: make(chan struct{}),
			release: make(chan struct{}),
		}
		oldDispatchDone := make(chan struct{})
		go func() {
			oldInformer.dispatchAdd(obj, true)
			close(oldDispatchDone)
		}()
		<-obj.entered

		oldInformer.stopNow()
		newInformer := newTestInformer()
		newInformer.syncImmediately = false
		registerResult := make(chan error, 1)
		go func() { registerResult <- h.Register(ctx, newInformer) }()
		synctest.Wait()
		g.Expect(newInformer.numHandlers()).To(Equal(1))

		close(obj.release)
		<-oldDispatchDone

		h.pendingDeletesLock.RLock()
		staleUIDRecorded := h.initialObjectUIDs.Has("uid-1")
		h.pendingDeletesLock.RUnlock()

		newInformer.sync()
		synctest.Wait()
		g.Expect(registerResult).To(Receive(BeNil()))

		g.Expect(staleUIDRecorded).To(BeFalse(), "old generation event modified the new generation's initial list")
		// The new informer's initial list is empty, so the pending delete must
		// have been resolved instead of waiting for an event that never comes.
		g.Expect(h.WaitForGet(ctx, key)).To(Succeed())
	})
}

func TestLateOldGenerationDeleteCannotRemoveNewPendingDelete(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		g := NewWithT(t)
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()

		key := types.NamespacedName{Namespace: "default", Name: "foo"}
		h := NewHandler(logr.Discard())
		oldInformer := newTestInformer()
		g.Expect(h.Register(ctx, oldInformer)).To(Succeed())

		// Block after the deletion goroutine's generation check, before it
		// removes the pending delete.
		obj := &blockingNamespaceObject{
			namespace: key.Namespace,
			name:      key.Name,
			uid:       "uid-1",
			entered:   make(chan struct{}),
			release:   make(chan struct{}),
		}
		go oldInformer.dispatchDelete(obj)
		<-obj.entered

		oldInformer.stopNow()
		newInformer := newTestInformer()
		g.Expect(h.Register(ctx, newInformer)).To(Succeed())
		h.AddPendingDelete(key, "uid-1")

		close(obj.release)
		synctest.Wait()

		h.pendingDeletesLock.RLock()
		pending := h.pendingDeletes[key].Has("uid-1")
		h.pendingDeletesLock.RUnlock()
		g.Expect(pending).To(BeTrue(), "old generation delete removed a new generation pending delete")
	})
}

func TestLateOldGenerationUpdateMayAdvanceObservedRV(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		g := NewWithT(t)
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()

		h := NewHandler(logr.Discard())
		oldInformer := newTestInformer()
		g.Expect(h.Register(ctx, oldInformer)).To(Succeed())

		// Block after the update goroutine's generation check, before it
		// observes the resource version.
		obj := &blockingResourceVersionObject{
			resourceVersion: "100",
			entered:         make(chan struct{}),
			release:         make(chan struct{}),
		}
		go oldInformer.dispatchUpdate(obj)
		<-obj.entered

		oldInformer.stopNow()
		newInformer := newTestInformer()
		g.Expect(h.Register(ctx, newInformer)).To(Succeed())

		close(obj.release)
		synctest.Wait()

		// This is intentionally allowed: the event's resourceVersion was assigned
		// before the replacement informer's LIST was requested, so etcd/list
		// ordering guarantees that snapshot is at least as new.
		g.Expect(h.observedRV.Load()).To(Equal(int64(100)))
	})
}

func TestWaitForGetReturnsInformerResetWhenInformerStops(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		g := NewWithT(t)
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()

		key := types.NamespacedName{Namespace: "default", Name: "foo"}
		h := NewHandler(logr.Discard())
		informer := newTestInformer()
		g.Expect(h.Register(ctx, informer)).To(Succeed())
		h.SetMinimumRV(key, 10)

		result := make(chan error, 1)
		go func() { result <- h.WaitForGet(ctx, key) }()
		synctest.Wait()
		g.Expect(result).NotTo(Receive())

		// RemoveInformer closes the informer's stop channel, but IsStopped only
		// becomes true once its Run returns. There is no event in this case.
		informer.requestStop()
		time.Sleep(informerStopCheckInterval)
		synctest.Wait()
		g.Expect(result).NotTo(Receive(), "a requested stop must not reset the waiter before IsStopped is true")

		informer.finishStop()
		time.Sleep(informerStopCheckInterval)
		synctest.Wait()
		g.Expect(result).To(Receive(MatchError(ErrInformerReset)))
	})
}

func TestWaitForGetReturnsInformerResetWhenInformerStopsWithPendingDelete(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		g := NewWithT(t)
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()

		key := types.NamespacedName{Namespace: "default", Name: "foo"}
		h := NewHandler(logr.Discard())
		informer := newTestInformer()
		g.Expect(h.Register(ctx, informer)).To(Succeed())
		h.AddPendingDelete(key, "uid-1")

		result := make(chan error, 1)
		go func() { result <- h.WaitForGet(ctx, key) }()
		synctest.Wait()
		g.Expect(result).NotTo(Receive())

		informer.requestStop()
		time.Sleep(informerStopCheckInterval)
		synctest.Wait()
		g.Expect(result).NotTo(Receive(), "a requested stop must not reset the pending-delete waiter before IsStopped is true")

		informer.finishStop()
		time.Sleep(informerStopCheckInterval)
		synctest.Wait()
		g.Expect(result).To(Receive(MatchError(ErrInformerReset)))
	})
}

func TestRegisterReturnsErrorForStoppedInformer(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		g := NewWithT(t)
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()

		informer := newTestInformer()
		informer.stopNow()
		err := NewHandler(logr.Discard()).Register(ctx, informer)
		g.Expect(err).To(HaveOccurred())
		g.Expect(errors.Is(err, ErrInformerReset)).To(BeTrue())
	})
}

type blockingUIDObject struct {
	cacheapi.Object
	uid     types.UID
	entered chan struct{}
	release chan struct{}
}

func (o *blockingUIDObject) GetUID() types.UID {
	close(o.entered)
	<-o.release
	return o.uid
}

func (o *blockingUIDObject) GetResourceVersion() string {
	return "1"
}

type blockingNamespaceObject struct {
	cacheapi.Object
	namespace string
	name      string
	uid       types.UID
	entered   chan struct{}
	release   chan struct{}
}

func (o *blockingNamespaceObject) GetNamespace() string {
	close(o.entered)
	<-o.release
	return o.namespace
}

func (o *blockingNamespaceObject) GetName() string {
	return o.name
}

func (o *blockingNamespaceObject) GetUID() types.UID {
	return o.uid
}

func (o *blockingNamespaceObject) GetResourceVersion() string {
	return "1"
}

type blockingResourceVersionObject struct {
	cacheapi.Object
	resourceVersion string
	entered         chan struct{}
	release         chan struct{}
}

func (o *blockingResourceVersionObject) GetResourceVersion() string {
	close(o.entered)
	<-o.release
	return o.resourceVersion
}

type testInformer struct {
	cacheapi.Informer

	mu              sync.Mutex
	handlers        []toolscache.ResourceEventHandler
	registration    *testRegistration
	initialObjects  []cacheapi.Object
	stopRequested   bool
	stopped         bool
	syncImmediately bool
}

func newTestInformer() *testInformer {
	return &testInformer{syncImmediately: true}
}

func (i *testInformer) AddEventHandler(handler toolscache.ResourceEventHandler) (toolscache.ResourceEventHandlerRegistration, error) {
	i.mu.Lock()
	defer i.mu.Unlock()
	if i.stopped {
		return nil, context.Canceled
	}

	i.handlers = append(i.handlers, handler)
	registration := &testRegistration{done: make(chan struct{})}
	i.registration = registration
	// client-go replays the informer store to a handler which is added after the
	// informer was started. HasSyncedChecker completes only after that replay.
	for _, obj := range i.initialObjects {
		handler.OnAdd(obj, true)
	}
	if i.syncImmediately {
		registration.sync()
	}
	return registration, nil
}

func (i *testInformer) IsStopped() bool {
	i.mu.Lock()
	defer i.mu.Unlock()
	return i.stopped
}

func (i *testInformer) requestStop() {
	i.mu.Lock()
	defer i.mu.Unlock()
	i.stopRequested = true
}

func (i *testInformer) finishStop() {
	i.mu.Lock()
	defer i.mu.Unlock()
	i.stopped = true
}

// stopNow models a removal whose run loop has already exited. Tests that are
// not exercising the asynchronous stop window use this to remain deterministic.
func (i *testInformer) stopNow() {
	i.requestStop()
	i.finishStop()
}

func (i *testInformer) sync() {
	i.mu.Lock()
	registration := i.registration
	i.mu.Unlock()
	registration.sync()
}

func (i *testInformer) numHandlers() int {
	i.mu.Lock()
	defer i.mu.Unlock()
	return len(i.handlers)
}

func (i *testInformer) dispatchAdd(obj cacheapi.Object, isInInitialList bool) {
	i.dispatch(func(h toolscache.ResourceEventHandler) { h.OnAdd(obj, isInInitialList) })
}

func (i *testInformer) dispatchUpdate(obj cacheapi.Object) {
	i.dispatch(func(h toolscache.ResourceEventHandler) { h.OnUpdate(nil, obj) })
}

func (i *testInformer) dispatchDelete(obj cacheapi.Object) {
	i.dispatch(func(h toolscache.ResourceEventHandler) { h.OnDelete(obj) })
}

func (i *testInformer) dispatch(event func(h toolscache.ResourceEventHandler)) {
	i.mu.Lock()
	handlers := append([]toolscache.ResourceEventHandler(nil), i.handlers...)
	i.mu.Unlock()
	for _, h := range handlers {
		event(h)
	}
}

type testRegistration struct {
	toolscache.ResourceEventHandlerRegistration
	once sync.Once
	done chan struct{}
}

func (r *testRegistration) sync() {
	r.once.Do(func() { close(r.done) })
}

func (r *testRegistration) HasSyncedChecker() toolscache.DoneChecker {
	return testDoneChecker{done: r.done}
}

type testDoneChecker struct {
	toolscache.DoneChecker
	done chan struct{}
}

func (c testDoneChecker) Done() <-chan struct{} {
	return c.done
}
