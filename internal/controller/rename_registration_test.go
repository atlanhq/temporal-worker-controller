// Copyright 2025 The Atlan Authors
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.

package controller

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/go-logr/logr"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	temporaliov1alpha1 "github.com/temporalio/temporal-worker-controller/api/v1alpha1"
	"github.com/temporalio/temporal-worker-controller/internal/k8s"
	"github.com/temporalio/temporal-worker-controller/internal/planner"
	"github.com/temporalio/temporal-worker-controller/internal/temporal"
	"go.temporal.io/api/serviceerror"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/record"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

const sharedName = "ns/app"

// renameVersions keys the fake Temporal versions by worker deployment name and build, so a TWD's
// previous record and the shared name are distinct, and answers each name's Current build.
type renameVersions struct {
	*fakeTemporalVersions
	mu       sync.Mutex
	current  map[string]string
	curErr   map[string]error
	curCalls int
}

func versionKey(wdn, build string) string { return wdn + "|" + build }

func (v *renameVersions) describe(ctx context.Context, twd *temporaliov1alpha1.TemporalWorkerDeployment, wdn, build string) ([]versionQueue, error) {
	return v.fakeTemporalVersions.describe(ctx, twd, wdn, versionKey(wdn, build))
}

func (v *renameVersions) poll(ctx context.Context, twd *temporaliov1alpha1.TemporalWorkerDeployment, wdn, build string, q versionQueue) error {
	return v.fakeTemporalVersions.poll(ctx, twd, wdn, versionKey(wdn, build), q)
}

func (v *renameVersions) currentBuild(_ context.Context, _ *temporaliov1alpha1.TemporalWorkerDeployment, wdn string) (string, error) {
	v.mu.Lock()
	defer v.mu.Unlock()
	v.curCalls++
	if err := v.curErr[wdn]; err != nil {
		return "", err
	}
	return v.current[wdn], nil
}

func (v *renameVersions) setCurrentError(wdn string, err error) {
	v.mu.Lock()
	defer v.mu.Unlock()
	v.curErr[wdn] = err
}

func (v *renameVersions) calls() int {
	v.mu.Lock()
	defer v.mu.Unlock()
	return v.curCalls
}

// renameTWD is an opted-in TWD on the shared worker deployment name, with a base pool on "q-<name>"
// and an "od" variant on "q-<name>-od", no Current version, and target build "b2" not yet registered.
func renameTWD(name string) *temporaliov1alpha1.TemporalWorkerDeployment {
	twd := &temporaliov1alpha1.TemporalWorkerDeployment{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "ns", UID: types.UID("uid-" + name),
			Annotations: map[string]string{RegistrationAnnotation: "true"}},
		Spec: temporaliov1alpha1.TemporalWorkerDeploymentSpec{
			WorkerScaling: &temporaliov1alpha1.WorkerScalingConfig{TaskQueue: "q-" + name, MinReplicaCount: int32Ptr(0)},
			Variants:      []temporaliov1alpha1.WorkerVariant{{Name: "od", TaskQueueSuffix: "-od"}},
		},
	}
	twd.Spec.WorkerOptions.TemporalNamespace = "default"
	twd.Spec.WorkerOptions.WorkerDeploymentName = sharedName
	twd.Spec.WorkerOptions.UnsafeCustomBuildID = "b2"
	twd.Status.TargetVersion.BuildID = "b2"
	twd.Status.TargetVersion.Status = temporaliov1alpha1.VersionStatusNotRegistered
	return twd
}

// oldDeployment is a TWD's Deployment of an old build recorded under a previous worker deployment
// name. variant "" is the base pool.
func oldDeployment(twd *temporaliov1alpha1.TemporalWorkerDeployment, build, wdn, variant string, replicas int32, created time.Time) *appsv1.Deployment {
	name := fmt.Sprintf("%s-%s", twd.Name, build)
	labels := map[string]string{k8s.BuildIDLabel: build}
	if variant != "" {
		name = fmt.Sprintf("%s-%s-%s", twd.Name, variant, build)
		labels[k8s.VariantLabel] = variant
	}
	selector := map[string]string{k8s.BuildIDLabel: build}
	podLabels := map[string]string{k8s.BuildIDLabel: build}
	isController := true
	return &appsv1.Deployment{
		ObjectMeta: metav1.ObjectMeta{
			Name: name, Namespace: twd.Namespace, Labels: labels,
			CreationTimestamp: metav1.NewTime(created),
			OwnerReferences: []metav1.OwnerReference{{
				APIVersion: temporaliov1alpha1.GroupVersion.String(), Kind: "TemporalWorkerDeployment",
				Name: twd.Name, UID: twd.UID, Controller: &isController,
			}},
		},
		Spec: appsv1.DeploymentSpec{
			Replicas: &replicas,
			Selector: &metav1.LabelSelector{MatchLabels: selector},
			Template: corev1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{Labels: podLabels},
				Spec: corev1.PodSpec{Containers: []corev1.Container{{
					Name: "worker",
					Env:  []corev1.EnvVar{{Name: k8s.TemporalDeploymentNameEnvVar, Value: wdn}},
				}}},
			},
		},
	}
}

type renameEnv struct {
	r    *TemporalWorkerDeploymentReconciler
	rec  *record.FakeRecorder
	twds []*temporaliov1alpha1.TemporalWorkerDeployment
	f    *renameVersions
}

func (e *renameEnv) twd(name string) *temporaliov1alpha1.TemporalWorkerDeployment {
	for _, t := range e.twds {
		if t.Name == name {
			return t
		}
	}
	return nil
}

func (e *renameEnv) register(t *testing.T) {
	t.Helper()
	for _, twd := range e.twds {
		e.r.registerTargetVersion(context.Background(), logr.Discard(), twd)
	}
}

func (e *renameEnv) setBusy(t *testing.T, name string, replicas int32) {
	t.Helper()
	var d appsv1.Deployment
	require.NoError(t, e.r.Get(context.Background(), types.NamespacedName{Namespace: "ns", Name: name}, &d))
	d.Spec.Replicas = &replicas
	require.NoError(t, e.r.Update(context.Background(), &d))
}

// renameFixture builds one TWD per name, each with base and od Deployments of build "b1" recorded
// under "ns/<name>", whose record's Current build is "b1" and holds the queues of "q-<name>".
func renameFixture(t *testing.T, names ...string) *renameEnv {
	t.Helper()
	var objs []client.Object
	var twds []*temporaliov1alpha1.TemporalWorkerDeployment
	base := &fakeTemporalVersions{versions: map[string][]versionQueue{}, workerBuild: "b2"}
	rv := &renameVersions{fakeTemporalVersions: base, current: map[string]string{}, curErr: map[string]error{}}
	created := time.Now().Add(-time.Hour)
	for _, n := range names {
		twd := renameTWD(n)
		twds = append(twds, twd)
		old := "ns/" + n
		objs = append(objs, twd,
			oldDeployment(twd, "b1", old, "", 0, created),
			oldDeployment(twd, "b1", old, "od", 0, created))
		base.versions[versionKey(old, "b1")] = []versionQueue{{"q-" + n, wf}, {"q-" + n, act}, {"q-" + n + "-od", act}}
		rv.current[old] = "b1"
	}
	r, rec := newTestReconciler(objs)
	rec.Events = make(chan string, 100)
	r.describeVersionQueues = rv.describe
	r.pollVersionQueue = rv.poll
	r.describePollers = base.pollers
	r.describeCurrentBuild = rv.currentBuild
	return &renameEnv{r: r, rec: rec, twds: twds, f: rv}
}

func (e *renameEnv) pairsOf(names ...string) []versionQueue {
	var out []versionQueue
	for _, n := range names {
		out = append(out, versionQueue{"q-" + n, wf}, versionQueue{"q-" + n, act}, versionQueue{"q-" + n + "-od", act})
	}
	return out
}

// The first version of a shared worker deployment registers from the previous records of every TWD
// moving onto it: every pool but the canary's base starts at zero and promotion waits for the
// canary's worker.
func TestRenameRegistration_RegistersEveryPoolButTheCanaryBase(t *testing.T) {
	e := renameFixture(t, "a", "b", "c")
	e.f.workerBuild = ""

	e.register(t)

	for _, twd := range e.twds {
		assert.True(t, e.r.registrationAppliesTo(twd), twd.Name)
		assert.False(t, registrationApplies(twd), "there is no Current version to read")
		assert.True(t, e.r.registration.registers(twd.UID, "b2", "od"), twd.Name)
		assert.Equal(t, twd.Name != "a", e.r.registration.registers(twd.UID, "b2", ""), "only the canary a keeps its base worker: "+twd.Name)
		assert.True(t, e.r.promotionHeld(twd), twd.Name)
	}
	want := []versionQueue{{"q-a-od", act}}
	want = append(want, e.pairsOf("b", "c")...)
	assert.ElementsMatch(t, want, e.f.polls)
	assert.True(t, hasEvent(drainEvents(e.rec), ReasonVersionRegistered))

	// The canary's worker polls and registers its base queue: the hold lifts for every TWD.
	e.f.workerBuild = "b2"
	key := versionKey(sharedName, "b2")
	e.f.versions[key] = append(e.f.versions[key], versionQueue{"q-a", wf}, versionQueue{"q-a", act})
	e.register(t)
	for _, twd := range e.twds {
		assert.False(t, e.r.promotionHeld(twd), twd.Name)
	}
}

// A TWD whose previous record cannot be read leaves every TWD on the worker deployment without
// registration, so every pool keeps today's warm worker, and promotion is held until the lookup
// succeeds.
func TestRenameRegistration_SiblingWithoutSourceDisablesRegistration(t *testing.T) {
	t.Run("current build cannot be read", func(t *testing.T) {
		e := renameFixture(t, "a", "b", "c")
		e.f.setCurrentError("ns/b", errors.New("unavailable"))

		e.register(t)

		for _, twd := range e.twds {
			assert.False(t, e.r.registrationAppliesTo(twd), twd.Name)
			for _, variant := range []string{"", "od"} {
				assert.False(t, e.r.registration.registers(twd.UID, "b2", variant), twd.Name)
			}
			assert.True(t, e.r.promotionHeld(twd), twd.Name)
		}
		assert.Empty(t, e.f.polls)
	})
	t.Run("previous record's queues cannot be read", func(t *testing.T) {
		e := renameFixture(t, "a", "b", "c")
		e.r.describeVersionQueues = func(ctx context.Context, twd *temporaliov1alpha1.TemporalWorkerDeployment, wdn, build string) ([]versionQueue, error) {
			if wdn == "ns/b" {
				return nil, errors.New("unavailable")
			}
			return e.f.describe(ctx, twd, wdn, build)
		}

		e.register(t)

		for _, twd := range e.twds {
			for _, variant := range []string{"", "od"} {
				assert.False(t, e.r.registration.registers(twd.UID, "b2", variant), twd.Name)
			}
		}
		assert.Empty(t, e.f.polls)
	})
}

func TestRenameRegistration_NoSource(t *testing.T) {
	t.Run("the previous Current build has no Deployment of this TWD", func(t *testing.T) {
		e := renameFixture(t, "a")
		e.f.current["ns/a"] = "b0"

		e.register(t)

		assert.False(t, e.r.registrationAppliesTo(e.twd("a")))
		assert.Empty(t, e.f.polls)
	})
	t.Run("the previous record has no Current version", func(t *testing.T) {
		e := renameFixture(t, "a")
		e.f.current["ns/a"] = ""

		e.register(t)

		assert.False(t, e.r.registrationAppliesTo(e.twd("a")))
		assert.Empty(t, e.f.polls)
	})
	t.Run("the Deployment of the Current build is recorded under another name", func(t *testing.T) {
		e := renameFixture(t, "a")
		e.f.current["ns/other"] = "b1"
		newer := oldDeployment(e.twd("a"), "bx", "ns/other", "", 0, time.Now())
		require.NoError(t, e.r.Create(context.Background(), newer))

		src, err := e.r.findRenameSource(context.Background(), e.twd("a"))

		require.NoError(t, err)
		assert.Nil(t, src, "the record named by the newest Deployment is not that Deployment's own")
	})
}

func TestRenameRegistration_BrandNewTWDKeepsWarmWorkers(t *testing.T) {
	twd := renameTWD("fresh")
	r, _ := newTestReconciler([]client.Object{twd})
	v := &fakeTemporalVersions{versions: map[string][]versionQueue{}}
	rv := &renameVersions{fakeTemporalVersions: v, current: map[string]string{}, curErr: map[string]error{}}
	r.describeVersionQueues, r.pollVersionQueue, r.describeCurrentBuild = rv.describe, rv.poll, rv.currentBuild

	r.registerTargetVersion(context.Background(), logr.Discard(), twd)

	assert.False(t, r.registrationAppliesTo(twd))
	assert.False(t, r.promotionHeld(twd))
	assert.Empty(t, v.polls)
	assert.Zero(t, rv.calls(), "no previous name, nothing to read")
}

// A pool added in the same release has no queue in any previous record: it keeps its warm worker and
// promotion waits for that worker to register the queue.
func TestRenameRegistration_NewPoolKeepsItsWorkerAndHolds(t *testing.T) {
	e := renameFixture(t, "a", "b")
	e.f.versions[versionKey("ns/a", "b1")] = []versionQueue{{"q-a", wf}, {"q-a", act}}
	key := versionKey(sharedName, "b2")
	e.f.versions[key] = []versionQueue{{"q-a", wf}, {"q-a", act}} // the canary's worker registered

	e.register(t)

	a := e.twd("a")
	assert.False(t, e.r.registration.registers(a.UID, "b2", "od"), "no previous record holds q-a-od")
	assert.True(t, e.r.registration.registers(e.twd("b").UID, "b2", "od"))
	for _, twd := range e.twds {
		assert.True(t, e.r.promotionHeld(twd), "promotion waits for q-a-od: "+twd.Name)
	}

	e.f.versions[key] = append(e.f.versions[key], versionQueue{"q-a-od", act}) // the -od worker polled
	e.register(t)
	for _, twd := range e.twds {
		assert.False(t, e.r.promotionHeld(twd), twd.Name)
	}
}

// A pool whose previous Deployment has workers up keeps its warm worker. Reading it needs the
// previous-name Deployment, since there is no Current version.
func TestRenameRegistration_BusyPoolKeepsItsWorker(t *testing.T) {
	e := renameFixture(t, "a", "b")
	e.setBusy(t, "b-b1", 2)
	e.f.workerBuild = ""

	require.NotPanics(t, func() { e.register(t) })

	b := e.twd("b")
	assert.False(t, e.r.registration.registers(b.UID, "b2", ""), "the busy base pool keeps its worker")
	assert.True(t, e.r.registration.registers(b.UID, "b2", "od"))
	assert.True(t, e.r.currentPoolBusy(context.Background(), b, ""))
	assert.False(t, e.r.currentPoolBusy(context.Background(), b, "od"))
}

func TestRenameRegistration_PoolBusyWithoutCachedSourceKeepsWorker(t *testing.T) {
	e := renameFixture(t, "a")
	assert.True(t, e.r.currentPoolBusy(context.Background(), e.twd("a"), ""))
	assert.True(t, e.r.currentPoolBusy(context.Background(), e.twd("a"), "od"))
}

// A rename-applies TWD whose registration has not run is held, as with a Current version.
func TestRenameRegistration_PromotionHeldFailsClosed(t *testing.T) {
	e := renameFixture(t, "a", "b")
	a := e.twd("a")
	assert.False(t, e.r.promotionHeld(a), "no decision yet")

	e.r.resolveRename(context.Background(), logr.Discard(), a)

	assert.True(t, e.r.renameApplies(a))
	assert.Nil(t, e.r.registration.get(a.UID))
	assert.True(t, e.r.promotionHeld(a))
}

func TestFindRenameSource_PicksTheNewestPreviousName(t *testing.T) {
	e := renameFixture(t, "a")
	a := e.twd("a")
	older := oldDeployment(a, "b0", "ns/older", "", 0, time.Now().Add(-48*time.Hour))
	require.NoError(t, e.r.Create(context.Background(), older))
	e.f.current["ns/older"] = "b0"

	src, err := e.r.findRenameSource(context.Background(), a)

	require.NoError(t, err)
	require.NotNil(t, src)
	assert.Equal(t, "ns/a", src.name)
	assert.Equal(t, "b1", src.buildID)
	assert.Equal(t, "a-b1", src.base.Name)
	assert.Equal(t, "a-od-b1", src.variants["od"].Name)
}

// The decision stays for the build once made, so a lookup that fails mid-release cannot bring the
// pools' floors back; a new target build decides afresh.
func TestRenameRegistration_DecisionIsStickyPerBuild(t *testing.T) {
	e := renameFixture(t, "a", "b")
	a := e.twd("a")
	e.r.resolveRename(context.Background(), logr.Discard(), a)
	require.True(t, e.r.renameApplies(a))
	calls := e.f.calls()

	e.r.renames.forget(e.twd("b").UID)
	e.f.setCurrentError("ns/b", errors.New("unavailable"))
	e.r.resolveRename(context.Background(), logr.Discard(), a)
	assert.True(t, e.r.renameApplies(a))
	assert.Equal(t, calls, e.f.calls(), "a standing decision makes no Temporal calls")

	a.Status.TargetVersion.BuildID = "b3"
	assert.False(t, e.r.renameApplies(a), "a new target build is decided afresh")
}

func TestRenameRegistration_UndecidedLookupIsRetried(t *testing.T) {
	e := renameFixture(t, "a", "b")
	a := e.twd("a")
	e.f.setCurrentError("ns/b", errors.New("unavailable"))
	e.r.resolveRename(context.Background(), logr.Discard(), a)
	assert.False(t, e.r.renameApplies(a))

	e.f.setCurrentError("ns/b", nil)
	e.r.resolveRename(context.Background(), logr.Discard(), a)
	assert.True(t, e.r.renameApplies(a))
}

// A registered target pool has no warm-start floor; the canary's base, which registers itself, does.
func TestRenameRegistration_RegisteredPoolsHaveNoFloor(t *testing.T) {
	e := renameFixture(t, "a", "b")
	e.f.workerBuild = ""
	e.register(t)

	b := e.twd("b")
	for variant, wantMin := range map[string]int64{"": 0, "od": 0} {
		v := versionRef{IsTarget: true, Status: temporaliov1alpha1.VersionStatusNotRegistered,
			ControllerRegisters: e.r.registration.registers(b.UID, "b2", variant)}
		got, set := resolveMinReplicas(v, b)
		require.True(t, set)
		assert.Equal(t, wantMin, got, "variant %q", variant)
	}
	canary := versionRef{IsTarget: true, Status: temporaliov1alpha1.VersionStatusNotRegistered,
		ControllerRegisters: e.r.registration.registers(e.twd("a").UID, "b2", "")}
	got, set := resolveMinReplicas(canary, e.twd("a"))
	require.True(t, set)
	assert.Equal(t, int64(1), got)
}

// Recording a sibling's source never undoes a decision that sibling already made for the build.
func TestRenameCache_SetSourceKeepsTheDecision(t *testing.T) {
	var c renameCache
	src := &renameSource{name: "ns/a", buildID: "b1"}
	c.put("uid-a", renameEntry{targetBuild: "b2", src: src, applies: true})

	c.setSource("uid-a", "b2", &renameSource{name: "ns/a", buildID: "b1"})
	e, _ := c.get("uid-a")
	assert.True(t, e.applies, "same build keeps the decision")

	c.setSource("uid-a", "b3", src)
	e, _ = c.get("uid-a")
	assert.False(t, e.applies, "a new build starts undecided")
	assert.Equal(t, "b3", e.targetBuild)
}

// The queues the target must hold include a sibling's previous-record queues even after that
// sibling's cached source was dropped: it is looked up again rather than skipped.
func TestRenameRegistration_CurrentQueuesLooksUpADroppedSibling(t *testing.T) {
	e := renameFixture(t, "a", "b")
	e.register(t)
	a := e.twd("a")
	require.True(t, e.r.registrationAppliesTo(a))

	e.r.renames.forget(e.twd("b").UID)
	got, err := e.r.currentQueues(context.Background(), logr.Discard(), a, e.r.describeVersionQueues)

	require.NoError(t, err)
	assert.ElementsMatch(t, e.pairsOf("a", "b"), got)
}

// A dropped sibling whose lookup then fails makes the queue read fail, rather than shrinking the set of
// queues and types the target must hold.
func TestRenameRegistration_CurrentQueuesFailsOnASiblingLookupError(t *testing.T) {
	e := renameFixture(t, "a", "b")
	e.register(t)
	a := e.twd("a")
	require.True(t, e.r.registrationAppliesTo(a))

	e.r.renames.forget(e.twd("b").UID)
	e.f.setCurrentError("ns/b", errors.New("unavailable"))
	got, err := e.r.currentQueues(context.Background(), logr.Discard(), a, e.r.describeVersionQueues)

	require.Error(t, err)
	assert.Nil(t, got)
}

// startedAtZeroBase is a target base Deployment the controller created at zero, with availableReplicas
// workers up.
func startedAtZeroBase(available int32) *appsv1.Deployment {
	d := &appsv1.Deployment{ObjectMeta: metav1.ObjectMeta{Name: "b-b2", Namespace: "ns",
		Annotations: map[string]string{StartedAtZeroAnnotation: "true"}}}
	d.Status.AvailableReplicas = available
	return d
}

// A base pool started at zero on the rename path stays held even when the in-memory registration
// state stops holding it, so a build whose canary never started is not promoted for the shared name.
func TestRenameRegistration_StartedAtZeroBaseHoldsWithoutRegistrationState(t *testing.T) {
	t.Run("the TWD opts out mid-release", func(t *testing.T) {
		e := renameFixture(t, "a", "b", "c")
		e.f.workerBuild = "" // the canary's worker never polls
		e.register(t)
		b := e.twd("b")
		require.True(t, e.r.registration.registers(b.UID, "b2", ""), "b's base starts at zero")

		delete(b.Annotations, RegistrationAnnotation)
		require.False(t, e.r.promotionHeld(b), "registration no longer holds b")
		assert.True(t, e.r.holdPromotion(b, startedAtZeroBase(0)))
	})
	t.Run("a restart empties the caches and one lookup fails", func(t *testing.T) {
		e := renameFixture(t, "a", "b", "c")
		e.f.workerBuild = ""
		e.register(t)
		b := e.twd("b")

		e.r.renames = renameCache{}
		e.r.registration = registrationCache{}
		e.f.setCurrentError("ns/c", errors.New("unavailable"))
		e.r.registerTargetVersion(context.Background(), logr.Discard(), b)
		require.False(t, e.r.registrationAppliesTo(b), "registration no longer applies to b")
		require.True(t, e.r.promotionHeld(b), "the failed lookup holds b")
		assert.True(t, e.r.holdPromotion(b, startedAtZeroBase(0)))
	})
	t.Run("a worker of the base pool lifts the hold", func(t *testing.T) {
		e := renameFixture(t, "a", "b")
		b := e.twd("b")
		delete(b.Annotations, RegistrationAnnotation)
		assert.False(t, e.r.holdPromotion(b, startedAtZeroBase(1)))
	})
	t.Run("a target that is already Current is not held", func(t *testing.T) {
		e := renameFixture(t, "a", "b")
		b := e.twd("b")
		delete(b.Annotations, RegistrationAnnotation)
		b.Status.CurrentVersion = &temporaliov1alpha1.CurrentWorkerDeploymentVersion{
			BaseWorkerDeploymentVersion: temporaliov1alpha1.BaseWorkerDeploymentVersion{BuildID: "b2"}}
		assert.False(t, e.r.holdPromotion(b, startedAtZeroBase(0)))
	})
}

// A rename that keeps the build ID is not a rename: the build already ran under the previous name,
// so the base controller path handles it.
func TestRenameRegistration_SameBuildIsNotARename(t *testing.T) {
	e := renameFixture(t, "a")
	e.f.current["ns/a"] = "b2"
	require.NoError(t, e.r.Create(context.Background(),
		oldDeployment(e.twd("a"), "b2", "ns/a", "", 0, time.Now().Add(-time.Minute))))

	e.register(t)

	assert.False(t, e.r.registrationAppliesTo(e.twd("a")))
	assert.False(t, e.r.promotionHeld(e.twd("a")))
	assert.Empty(t, e.f.polls)
}

// A rollout gate pins test workflows to the target before promotion, so the TWD never registers from
// previous names.
func TestRenameRegistration_GateOptsOut(t *testing.T) {
	e := renameFixture(t, "a")
	a := e.twd("a")
	a.Spec.RolloutStrategy.Gate = &temporaliov1alpha1.GateWorkflowConfig{WorkflowType: "gate"}

	e.register(t)

	assert.False(t, renameCandidate(a))
	assert.False(t, e.r.registrationAppliesTo(a))
	assert.Empty(t, e.f.polls)
}

// A source lookup that errors holds the canary after a restart, instead of leaving it free to promote
// on synthetic registrations; the next successful lookup applies the rename again.
func TestRenameRegistration_LookupErrorHoldsUntilItClears(t *testing.T) {
	e := renameFixture(t, "a", "b")
	e.f.workerBuild = ""
	e.register(t)
	a := e.twd("a")
	require.True(t, e.r.registrationAppliesTo(a))

	e.r.renames = renameCache{}
	e.r.registration = registrationCache{}
	e.f.setCurrentError("ns/a", errors.New("unavailable"))
	e.r.registerTargetVersion(context.Background(), logr.Discard(), a)

	assert.False(t, e.r.registrationAppliesTo(a))
	assert.True(t, e.r.renameLookupPending(a))
	assert.True(t, e.r.promotionHeld(a))

	e.f.setCurrentError("ns/a", nil)
	e.r.registerTargetVersion(context.Background(), logr.Discard(), a)

	assert.True(t, e.r.renameApplies(a))
	assert.False(t, e.r.renameLookupPending(a))
	assert.True(t, e.r.promotionHeld(a), "the registration pass holds until the canary's worker polls")
	assert.NotNil(t, e.r.registration.get(a.UID))
}

// A lookup that keeps failing holds only for the registration grace: every pool kept its warm worker
// meanwhile, so the planner's own checks take over.
func TestRenameRegistration_LookupErrorHoldIsBoundedByTheGrace(t *testing.T) {
	e := renameFixture(t, "a", "b")
	a := e.twd("a")
	e.f.setCurrentError("ns/a", errors.New("unavailable"))
	e.r.registerTargetVersion(context.Background(), logr.Discard(), a)
	require.True(t, e.r.promotionHeld(a))

	en, _ := e.r.renames.get(a.UID)
	en.failedSince = time.Now().Add(-registrationGrace - time.Second)
	e.r.renames.put(a.UID, en)
	e.r.registerTargetVersion(context.Background(), logr.Discard(), a)

	assert.False(t, e.r.renameLookupPending(a))
	assert.False(t, e.r.promotionHeld(a))
	en, _ = e.r.renames.get(a.UID)
	assert.True(t, en.lookupFailed, "the failure stays recorded; only the hold expires")
}

// A record that does not exist is "no previous name", not a failed lookup.
func TestRenameRegistration_NotFoundRecordIsNoSource(t *testing.T) {
	e := renameFixture(t, "a")
	e.f.setCurrentError("ns/a", serviceerror.NewNotFound("worker deployment not found"))
	e.r.describeCurrentBuild = func(ctx context.Context, twd *temporaliov1alpha1.TemporalWorkerDeployment, wdn string) (string, error) {
		build, err := e.f.currentBuild(ctx, twd, wdn)
		if isNotFound(err) {
			return "", nil
		}
		return build, err
	}

	e.register(t)

	assert.False(t, e.r.promotionHeld(e.twd("a")))
	assert.False(t, e.r.registrationAppliesTo(e.twd("a")))
}

// A sibling lookup that errors after twd decided keeps the decision and sets no hold that would block
// the normal path.
func TestRenameRegistration_SiblingErrorAfterDecisionKeepsIt(t *testing.T) {
	e := renameFixture(t, "a", "b")
	a := e.twd("a")
	e.r.resolveRename(context.Background(), logr.Discard(), a)
	require.True(t, e.r.renameApplies(a))

	e.r.renames.forget(e.twd("b").UID)
	e.f.setCurrentError("ns/b", errors.New("unavailable"))
	e.r.resolveRename(context.Background(), logr.Discard(), a)

	assert.True(t, e.r.renameApplies(a))
	assert.False(t, e.r.renameLookupPending(a))
	en, _ := e.r.renames.get(a.UID)
	assert.False(t, en.lookupFailed)

	e.r.renames.setLookupFailed(a.UID, "b2", true)
	assert.False(t, e.r.renameLookupPending(a), "an applied decision is never pending")
}

// A sibling whose previous version no longer exists adds no queues; the other TWDs' queues remain.
func TestRenameRegistration_CurrentQueuesSkipsAGoneVersion(t *testing.T) {
	e := renameFixture(t, "a", "b", "c")
	e.register(t)
	a := e.twd("a")
	delete(e.f.versions, versionKey("ns/b", "b1"))

	got, err := e.r.currentQueues(context.Background(), logr.Discard(), a, e.r.describeVersionQueues)

	require.NoError(t, err)
	assert.ElementsMatch(t, e.pairsOf("a", "c"), got)
}

// addRenameTWD creates a TWD on the shared name after the others decided, with base and od Deployments
// of build "b1" recorded under "ns/<name>", whose record's Current build is "b1".
func (e *renameEnv) addRenameTWD(t *testing.T, name string, optIn bool) *temporaliov1alpha1.TemporalWorkerDeployment {
	t.Helper()
	twd := renameTWD(name)
	if !optIn {
		delete(twd.Annotations, RegistrationAnnotation)
	}
	old := "ns/" + name
	created := time.Now().Add(-time.Hour)
	for _, obj := range []client.Object{twd,
		oldDeployment(twd, "b1", old, "", 0, created),
		oldDeployment(twd, "b1", old, "od", 0, created)} {
		require.NoError(t, e.r.Create(context.Background(), obj))
	}
	twd.Status.TargetVersion.BuildID = "b2"
	twd.Status.TargetVersion.Status = temporaliov1alpha1.VersionStatusNotRegistered
	e.f.versions[versionKey(old, "b1")] = []versionQueue{{"q-" + name, wf}, {"q-" + name, act}, {"q-" + name + "-od", act}}
	e.f.mu.Lock()
	e.f.current[old] = "b1"
	e.f.mu.Unlock()
	e.twds = append(e.twds, twd)
	return twd
}

// A sibling that does not opt in, or has a rollout gate, promotes the shared version on its own checks,
// so no TWD on the worker deployment registers from previous names: every pool keeps its warm worker
// and nothing holds promotion.
func TestRenameRegistration_SiblingNotOptedInOrGatedDisablesRegistration(t *testing.T) {
	for name, change := range map[string]func(*temporaliov1alpha1.TemporalWorkerDeployment){
		"not opted in": func(b *temporaliov1alpha1.TemporalWorkerDeployment) {
			delete(b.Annotations, RegistrationAnnotation)
		},
		"rollout gate": func(b *temporaliov1alpha1.TemporalWorkerDeployment) {
			b.Spec.RolloutStrategy.Gate = &temporaliov1alpha1.GateWorkflowConfig{WorkflowType: "gate"}
		},
	} {
		t.Run(name, func(t *testing.T) {
			e := renameFixture(t, "a", "b", "c")
			b := e.twd("b")
			var stored temporaliov1alpha1.TemporalWorkerDeployment
			require.NoError(t, e.r.Get(context.Background(), types.NamespacedName{Namespace: "ns", Name: "b"}, &stored))
			change(&stored)
			require.NoError(t, e.r.Update(context.Background(), &stored))
			change(b)

			e.register(t)

			for _, twd := range e.twds {
				assert.False(t, e.r.registrationAppliesTo(twd), twd.Name)
				for _, variant := range []string{"", "od"} {
					assert.False(t, e.r.registration.registers(twd.UID, "b2", variant), twd.Name)
				}
				assert.False(t, e.r.promotionHeld(twd), twd.Name)
			}
			assert.Empty(t, e.f.polls)
		})
	}
}

// A TWD that moves onto the shared name after the others decided never undoes their decision. One that
// does not opt in keeps its own warm workers; one that opts in registers from its own previous name.
func TestRenameRegistration_SiblingJoiningAfterTheDecision(t *testing.T) {
	t.Run("does not opt in", func(t *testing.T) {
		e := renameFixture(t, "a", "b")
		e.f.workerBuild = ""
		e.register(t)
		for _, twd := range e.twds {
			require.True(t, e.r.registrationAppliesTo(twd), twd.Name)
		}

		c := e.addRenameTWD(t, "c", false)
		e.register(t)

		for _, n := range []string{"a", "b"} {
			twd := e.twd(n)
			assert.True(t, e.r.registrationAppliesTo(twd), n)
			assert.True(t, e.r.registration.registers(twd.UID, "b2", "od"), n)
			assert.True(t, e.r.promotionHeld(twd), "the canary has not polled: "+n)
		}
		assert.False(t, e.r.registrationAppliesTo(c))
		for _, variant := range []string{"", "od"} {
			assert.False(t, e.r.registration.registers(c.UID, "b2", variant), "c keeps its warm workers")
		}
		assert.NotContains(t, e.f.polls, versionQueue{"q-c-od", act})
	})
	t.Run("opts in", func(t *testing.T) {
		e := renameFixture(t, "a", "b")
		e.f.workerBuild = ""
		e.register(t)

		c := e.addRenameTWD(t, "c", true)
		e.register(t)

		for _, twd := range e.twds {
			assert.True(t, e.r.registrationAppliesTo(twd), twd.Name)
			assert.True(t, e.r.registration.registers(twd.UID, "b2", "od"), twd.Name)
		}
		assert.True(t, e.r.registration.registers(c.UID, "b2", ""), "a stays the canary, so c's base registers")
		assert.Subset(t, e.f.polls, e.pairsOf("c"))
	})
}

// A release onto a new shared name goes from registration to promotion with no Current version: the
// planner holds every TWD until the canary's worker polls, then the canary promotes, and a TWD whose base
// started at zero follows once the shared version is Current.
func TestRenameRegistration_RegistersThroughToPromotionWithoutCurrent(t *testing.T) {
	e := renameFixture(t, "a", "b")
	e.f.workerBuild = ""
	e.register(t)
	a, b := e.twd("a"), e.twd("b")
	bases := map[string]*appsv1.Deployment{"a": nil, "b": startedAtZeroBase(0)}

	plan := func(twd *temporaliov1alpha1.TemporalWorkerDeployment) *planner.VersionConfig {
		t.Helper()
		st := twd.Status.DeepCopy()
		st.TargetVersion.Status = temporaliov1alpha1.VersionStatusInactive
		st.TargetVersion.HealthySince = &metav1.Time{Time: time.Now().Add(-time.Minute)}
		config := &planner.Config{
			RolloutStrategy: temporaliov1alpha1.RolloutStrategy{Strategy: temporaliov1alpha1.UpdateAllAtOnce},
			HoldPromotion:   e.r.holdPromotion(twd, bases[twd.Name]),
		}
		state := &temporal.TemporalWorkerState{Versions: map[string]*temporal.VersionInfo{"b2": {}}}
		p, err := planner.GeneratePlan(logr.Discard(), &k8s.DeploymentState{}, st, &twd.Spec, state,
			temporaliov1alpha1.TemporalConnectionSpec{}, config, sharedName, 0, nil, false, nil, twd.Name, twd.UID)
		require.NoError(t, err)
		return p.VersionConfig
	}

	assert.Nil(t, plan(a), "the canary's worker has not polled")
	assert.Nil(t, plan(b), "the canary's worker has not polled")

	e.f.workerBuild = "b2"
	key := versionKey(sharedName, "b2")
	e.f.versions[key] = append(e.f.versions[key], versionQueue{"q-a", wf}, versionQueue{"q-a", act})
	e.register(t)

	vc := plan(a)
	require.NotNil(t, vc, "the canary promotes once its worker registered its base queue")
	assert.True(t, vc.SetCurrent)
	assert.Equal(t, "b2", vc.BuildID)
	assert.Nil(t, plan(b), "b's base started at zero and has no worker of its own")

	b.Status.CurrentVersion = &temporaliov1alpha1.CurrentWorkerDeploymentVersion{
		BaseWorkerDeploymentVersion: temporaliov1alpha1.BaseWorkerDeploymentVersion{BuildID: "b2",
			Status: temporaliov1alpha1.VersionStatusCurrent}}
	assert.False(t, e.r.holdPromotion(b, bases["b"]), "the shared version is Current for b too")
}

// A sibling that does not opt in decides the rename even while another sibling's lookup fails, so the
// failed lookup holds no promotion.
func TestRenameRegistration_SiblingNotOptedInDecidesDespiteALookupError(t *testing.T) {
	e := renameFixture(t, "a", "b", "c")
	var stored temporaliov1alpha1.TemporalWorkerDeployment
	require.NoError(t, e.r.Get(context.Background(), types.NamespacedName{Namespace: "ns", Name: "c"}, &stored))
	delete(stored.Annotations, RegistrationAnnotation)
	require.NoError(t, e.r.Update(context.Background(), &stored))
	delete(e.twd("c").Annotations, RegistrationAnnotation)
	e.f.setCurrentError("ns/b", errors.New("unavailable"))

	a := e.twd("a")
	e.r.registerTargetVersion(context.Background(), logr.Discard(), a)

	assert.False(t, e.r.registrationAppliesTo(a))
	assert.False(t, e.r.renameLookupPending(a), "c rules the rename out; b's failed lookup does not matter")
	assert.False(t, e.r.promotionHeld(a))
	assert.Empty(t, e.f.polls)
}
