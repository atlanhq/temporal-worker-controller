// Copyright 2025 The Atlan Authors
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.

package controller

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"sync"
	"time"

	"github.com/go-logr/logr"
	temporaliov1alpha1 "github.com/temporalio/temporal-worker-controller/api/v1alpha1"
	"github.com/temporalio/temporal-worker-controller/internal/k8s"
	"go.temporal.io/api/workflowservice/v1"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/types"
)

// renameSource is the version a TWD's workers last ran under a previous worker deployment name.
type renameSource struct {
	// name and buildID are the previous worker deployment name and its Current build.
	name, buildID string
	// base is this TWD's Deployment of that build.
	base *corev1.ObjectReference
	// variants maps a variant name to this TWD's Deployment of that build.
	variants map[string]*corev1.ObjectReference
}

// renameEntry is the rename decision for one TWD's target build.
type renameEntry struct {
	targetBuild string
	src         *renameSource
	applies     bool
	// lookupFailed is set while a source lookup for this build ended in an error and no decision has
	// been made since; failedSince is when the first of those errors happened.
	lookupFailed bool
	failedSince  time.Time
}

// renameCache holds each TWD's rename source and decision. Sources are cached only when found, so a
// failed lookup is retried on the next reconcile.
type renameCache struct {
	mu      sync.Mutex
	entries map[types.UID]renameEntry
}

func (c *renameCache) get(twd types.UID) (renameEntry, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	e, ok := c.entries[twd]
	return e, ok
}

func (c *renameCache) put(twd types.UID, e renameEntry) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.entries == nil {
		c.entries = map[types.UID]renameEntry{}
	}
	c.entries[twd] = e
}

func (c *renameCache) forget(twd types.UID) {
	c.mu.Lock()
	defer c.mu.Unlock()
	delete(c.entries, twd)
}

// setSource records src as twd's source for buildID, keeping a decision already made for that build.
func (c *renameCache) setSource(twd types.UID, buildID string, src *renameSource) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.entries == nil {
		c.entries = map[types.UID]renameEntry{}
	}
	e := c.entries[twd]
	if e.targetBuild != buildID {
		e = renameEntry{targetBuild: buildID}
	}
	e.src = src
	c.entries[twd] = e
}

// source returns the cached source of twd for buildID.
func (c *renameCache) source(twd types.UID, buildID string) *renameSource {
	if e, ok := c.get(twd); ok && e.targetBuild == buildID {
		return e.src
	}
	return nil
}

// setLookupFailed records whether a source lookup for twd's buildID ended in an error, keeping any
// source and decision already recorded for that build.
func (c *renameCache) setLookupFailed(twd types.UID, buildID string, failed bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.entries == nil {
		c.entries = map[types.UID]renameEntry{}
	}
	e := c.entries[twd]
	if e.targetBuild != buildID {
		e = renameEntry{targetBuild: buildID}
	}
	if failed && !e.lookupFailed {
		e.failedSince = time.Now()
	}
	if !failed {
		e.failedSince = time.Time{}
	}
	e.lookupFailed = failed
	c.entries[twd] = e
}

// renameCandidate reports whether twd opts in and its target has no Current version on this worker
// deployment to take queues from, but still has to register before it can be promoted. A rollout gate
// opts out: it pins test workflows to the target before promotion, which synthetic registration does
// not account for.
func renameCandidate(twd *temporaliov1alpha1.TemporalWorkerDeployment) bool {
	st := &twd.Status
	if !registrationEnabled(twd) || st.TargetVersion.BuildID == "" || st.CurrentVersion != nil ||
		twd.Spec.RolloutStrategy.Gate != nil {
		return false
	}
	switch st.TargetVersion.Status {
	case "", temporaliov1alpha1.VersionStatusNotRegistered, temporaliov1alpha1.VersionStatusInactive:
		return true
	case temporaliov1alpha1.VersionStatusRamping, temporaliov1alpha1.VersionStatusCurrent,
		temporaliov1alpha1.VersionStatusDraining, temporaliov1alpha1.VersionStatusDrained:
		return false
	}
	return false
}

// renameApplies reports whether twd's target registers from the versions its TWD and siblings ran
// under their previous worker deployment names. It makes no calls: resolveRename decides.
func (r *TemporalWorkerDeploymentReconciler) renameApplies(twd *temporaliov1alpha1.TemporalWorkerDeployment) bool {
	if !renameCandidate(twd) {
		return false
	}
	e, ok := r.renames.get(twd.UID)
	return ok && e.applies && e.targetBuild == twd.Status.TargetVersion.BuildID
}

// renameLookupPending reports whether twd is a rename candidate whose source lookups have failed for
// less than the registration grace with no decision since. Every pool keeps its warm worker meanwhile,
// so after the grace a working build has polled for real and the planner's own checks apply. It
// makes no calls.
func (r *TemporalWorkerDeploymentReconciler) renameLookupPending(twd *temporaliov1alpha1.TemporalWorkerDeployment) bool {
	if !renameCandidate(twd) {
		return false
	}
	e, ok := r.renames.get(twd.UID)
	return ok && e.targetBuild == twd.Status.TargetVersion.BuildID && e.lookupFailed && !e.applies &&
		time.Since(e.failedSince) < registrationGrace
}

// resolveRename decides whether twd's target registers from previous-name versions: it does when
// every same-build TWD on the worker deployment opts in, has no rollout gate and has a previous-name
// version. Once true for a build it stays true, also when a TWD joins the worker deployment later: a
// decision that flipped mid-release would bring every pool's floor back and drop the hold. A lookup
// that fails is recorded, so promotion stays held until a lookup succeeds or the registration grace
// passes. Siblings are checked for opt-in and a gate before any lookup, so a sibling that rules the
// rename out decides it even while another sibling's lookup fails.
func (r *TemporalWorkerDeploymentReconciler) resolveRename(
	ctx context.Context,
	l logr.Logger,
	twd *temporaliov1alpha1.TemporalWorkerDeployment,
) {
	if !renameCandidate(twd) {
		return
	}
	target := twd.Status.TargetVersion.BuildID
	if r.renameApplies(twd) {
		return
	}
	src, err := r.renameSourceFor(ctx, l, twd, target)
	if err != nil {
		r.renames.setLookupFailed(twd.UID, target, true)
		return
	}
	if src == nil {
		r.renames.setLookupFailed(twd.UID, target, false)
		return
	}
	if src.buildID == target {
		l.Info("the target build is the build that ran under the previous name; not registering from previous names")
		r.renames.setLookupFailed(twd.UID, target, false)
		return
	}
	siblings, err := r.sameBuildSiblings(ctx, twd, target)
	if err != nil {
		l.Info("could not list the TWDs on this worker deployment; not registering from previous names", "error", err.Error())
		r.renames.setLookupFailed(twd.UID, target, true)
		return
	}
	for _, s := range siblings {
		// A sibling that does not opt in, or has a rollout gate, promotes the shared version on its
		// own checks, which wait for none of this TWD's queues.
		if !registrationEnabled(s) || s.Spec.RolloutStrategy.Gate != nil {
			l.Info("a TWD on this worker deployment does not opt in to registration or has a rollout gate; "+
				"not registering from previous names", "sibling", s.Name)
			r.renames.setLookupFailed(twd.UID, target, false)
			return
		}
	}
	for _, s := range siblings {
		sib, err := r.renameSourceFor(ctx, l, s, target)
		if err != nil {
			r.renames.setLookupFailed(twd.UID, target, true)
			return
		}
		if sib == nil {
			l.Info("a TWD on this worker deployment has no previous-name version; not registering from previous names",
				"sibling", s.Name)
			r.renames.setLookupFailed(twd.UID, target, false)
			return
		}
	}
	r.renames.put(twd.UID, renameEntry{targetBuild: target, src: src, applies: true})
}

// renameSourceFor returns t's cached source for build, or looks it up and caches it when found. It
// returns a nil source and nil error when t has no previous-name version, and an error when the
// lookup could not be completed.
func (r *TemporalWorkerDeploymentReconciler) renameSourceFor(
	ctx context.Context,
	l logr.Logger,
	t *temporaliov1alpha1.TemporalWorkerDeployment,
	build string,
) (*renameSource, error) {
	if src := r.renames.source(t.UID, build); src != nil {
		return src, nil
	}
	src, err := r.findRenameSource(ctx, t)
	if err != nil {
		l.Info("could not read the previous worker deployment version", "twd", t.Name, "error", err.Error())
		return nil, err
	}
	if src == nil {
		return nil, nil
	}
	r.renames.setSource(t.UID, build, src)
	return src, nil
}

// findRenameSource returns the version t's workers last ran under a previous worker deployment name:
// the Current build of the newest previous name recorded on t's own Deployments, provided t has a
// Deployment of that build recorded under that name, which shows the record's Current is t's own last
// version and not an unrelated record. It returns nil when there is none.
func (r *TemporalWorkerDeploymentReconciler) findRenameSource(
	ctx context.Context,
	t *temporaliov1alpha1.TemporalWorkerDeployment,
) (*renameSource, error) {
	wdn := k8s.ComputeWorkerDeploymentName(t)
	state, err := k8s.GetDeploymentState(ctx, r.Client, t.Namespace, t.Name, wdn)
	if err != nil {
		return nil, err
	}
	name := ""
	for i := len(state.DeploymentsByTime) - 1; i >= 0; i-- {
		if n := k8s.WorkerDeploymentNameFromDeployment(state.DeploymentsByTime[i]); n != "" && n != wdn {
			name = n
			break
		}
	}
	if name == "" {
		return nil, nil
	}
	describe := r.describeCurrentBuild
	if describe == nil {
		describe = r.describeCurrentBuildFromTemporal
	}
	build, err := describe(ctx, t, name)
	if err != nil {
		return nil, err
	}
	if build == "" {
		return nil, nil
	}
	d := state.Deployments[build]
	if d == nil || k8s.WorkerDeploymentNameFromDeployment(d) != name {
		return nil, nil
	}
	return &renameSource{name: name, buildID: build, base: state.DeploymentRefs[build],
		variants: state.VariantDeploymentRefs[build]}, nil
}

// describeCurrentBuildFromTemporal returns the Current build of a worker deployment, or "" when it has
// none or no record exists.
func (r *TemporalWorkerDeploymentReconciler) describeCurrentBuildFromTemporal(
	ctx context.Context,
	twd *temporaliov1alpha1.TemporalWorkerDeployment,
	wdn string,
) (string, error) {
	if r.TemporalClientPool == nil {
		return "", errors.New("no Temporal client pool")
	}
	c, err := r.temporalClientFor(ctx, twd)
	if err != nil {
		return "", err
	}
	resp, err := c.WorkflowService().DescribeWorkerDeployment(ctx, &workflowservice.DescribeWorkerDeploymentRequest{
		Namespace:      twd.Spec.WorkerOptions.TemporalNamespace,
		DeploymentName: wdn,
	})
	if isNotFound(err) {
		return "", nil
	}
	if err != nil {
		return "", fmt.Errorf("unable to describe worker deployment %s: %w", wdn, err)
	}
	return resp.GetWorkerDeploymentInfo().GetRoutingConfig().GetCurrentDeploymentVersion().GetBuildId(), nil
}

// currentQueues returns the queues and types the target must hold: those of the Current version, or,
// after a worker deployment name change, those each same-build TWD's previous-name version holds for
// the queues that TWD declares.
func (r *TemporalWorkerDeploymentReconciler) currentQueues(
	ctx context.Context,
	l logr.Logger,
	twd *temporaliov1alpha1.TemporalWorkerDeployment,
	describe func(context.Context, *temporaliov1alpha1.TemporalWorkerDeployment, string, string) ([]versionQueue, error),
) ([]versionQueue, error) {
	if cv := twd.Status.CurrentVersion; cv != nil {
		return describe(ctx, twd, k8s.ComputeWorkerDeploymentName(twd), cv.BuildID)
	}
	target := twd.Status.TargetVersion.BuildID
	siblings, err := r.sameBuildSiblings(ctx, twd, target)
	if err != nil {
		return nil, err
	}
	seen := map[versionQueue]bool{}
	var out []versionQueue
	for _, t := range append([]*temporaliov1alpha1.TemporalWorkerDeployment{twd}, siblings...) {
		// A TWD with no previous-name version adds no queues here; its queues then count as new
		// pools, whose own workers register them. A lookup that fails is an error, not "no
		// version": skipping it would drop that TWD's queue types from what the target must hold.
		src, err := r.renameSourceFor(ctx, l, t, target)
		if err != nil {
			return nil, err
		}
		if src == nil {
			continue
		}
		held, err := describe(ctx, t, src.name, src.buildID)
		if isNotFound(err) {
			continue // the previous version is gone, so it holds no queues
		}
		if err != nil {
			return nil, err
		}
		for _, q := range pairsFor(held, declaredQueues(t), nil) {
			if !seen[q] {
				seen[q] = true
				out = append(out, q)
			}
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].String() < out[j].String() })
	return out, nil
}

// renameRef returns twd's Deployment of its previous-name version for the pool, or nil.
func (r *TemporalWorkerDeploymentReconciler) renameRef(
	twd *temporaliov1alpha1.TemporalWorkerDeployment,
	variant string,
) *corev1.ObjectReference {
	src := r.renames.source(twd.UID, twd.Status.TargetVersion.BuildID)
	if src == nil {
		return nil
	}
	if variant == "" {
		return src.base
	}
	return src.variants[variant]
}

// replicasWanted reports whether the Deployment has workers wanted. It answers true when the
// Deployment can't be read, which keeps the pool's warm worker.
func (r *TemporalWorkerDeploymentReconciler) replicasWanted(ctx context.Context, ref *corev1.ObjectReference) bool {
	if ref == nil {
		return true
	}
	var d appsv1.Deployment
	if err := r.Get(ctx, types.NamespacedName{Namespace: ref.Namespace, Name: ref.Name}, &d); err != nil {
		return true
	}
	return d.Spec.Replicas == nil || *d.Spec.Replicas > 0
}
