// Unless explicitly stated otherwise all files in this repository are licensed under the MIT License.
//
// This product includes software developed at Datadog (https://www.datadoghq.com/). Copyright 2024 Datadog, Inc.

package controller

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/go-logr/logr"
	temporaliov1alpha1 "github.com/temporalio/temporal-worker-controller/api/v1alpha1"
	"github.com/temporalio/temporal-worker-controller/internal/controller/clientpool"
	"github.com/temporalio/temporal-worker-controller/internal/k8s"
	"github.com/temporalio/temporal-worker-controller/internal/planner"
	"github.com/temporalio/temporal-worker-controller/internal/temporal"
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/api/workflowservice/v1"
	sdkclient "go.temporal.io/sdk/client"
	sdkworker "go.temporal.io/sdk/worker"
	"google.golang.org/grpc/codes"
	grpcstatus "google.golang.org/grpc/status"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/record"
	"k8s.io/client-go/util/flowcontrol"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
)

var (
	apiGVStr = temporaliov1alpha1.GroupVersion.String()
)

const (
	// TODO(jlegrone): add this everywhere
	deployOwnerKey = ".metadata.controller"
	buildIDLabel   = "temporal.io/build-id"

	// wrtWorkerRefKey is the field index key for WorkerResourceTemplate by temporalWorkerDeploymentRef.name.
	wrtWorkerRefKey = ".spec.temporalWorkerDeploymentRef.name"

	// finalizerName is the finalizer added to TemporalWorkerDeployment and TemporalConnection
	// resources to prevent deletion before cleanup actions are taken. On TWD resources, it
	// ensures Temporal server-side versioning data is cleaned up. On TemporalConnection
	// resources, it prevents deletion while any TWD still references the connection.
	finalizerName = "temporal.io/delete-protection"

	// legacyTWDFinalizer and legacyTCFinalizer are the pre-v1.6 finalizer names used by the
	// atlanhq fork before #240 consolidated them into finalizerName. Objects created by the
	// old fork still carry these; the reconciler strips them once finalizerName is present, so
	// deletions are not blocked by a finalizer no controller recognizes. Transitional: remove
	// these and migrateFinalizer once every cluster has migrated off the legacy names.
	legacyTWDFinalizer = "temporal.io/worker-deployment-cleanup"
	legacyTCFinalizer  = "temporal.io/connection-in-use"
)

// getAPIKeySecretName extracts the secret name from a SecretKeySelector
func getAPIKeySecretName(secretRef *corev1.SecretKeySelector) (string, error) {
	if secretRef != nil && secretRef.Name != "" {
		return secretRef.Name, nil
	}

	return "", errors.New("API key secret name is not set")
}

func getTLSSecretName(secretRef *temporaliov1alpha1.SecretReference) (string, error) {
	if secretRef != nil && secretRef.Name != "" {
		return secretRef.Name, nil
	}

	return "", errors.New("TLS secret name is not set")
}

func resolveAuthSecretName(tc *temporaliov1alpha1.TemporalConnection) (clientpool.AuthMode, string, error) {
	if tc.Spec.MutualTLSSecretRef != nil {
		name, err := getTLSSecretName(tc.Spec.MutualTLSSecretRef)
		return clientpool.AuthModeTLS, name, err
	} else if tc.Spec.APIKeySecretRef != nil {
		name, err := getAPIKeySecretName(tc.Spec.APIKeySecretRef)
		return clientpool.AuthModeAPIKey, name, err
	}
	return clientpool.AuthModeNoCredentials, "", nil
}

// TemporalWorkerDeploymentReconciler reconciles a TemporalWorkerDeployment object
type TemporalWorkerDeploymentReconciler struct {
	client.Client
	Scheme             *runtime.Scheme
	TemporalClientPool *clientpool.ClientPool
	Recorder           record.EventRecorder

	// Disables panic recovery if true
	DisableRecoverPanic bool

	// When a Worker Deployment has the maximum number of versions (100 per Worker Deployment by default),
	// it will delete the oldest eligible version when a worker with the 101st version arrives.
	// If no versions are eligible for deletion, that worker's poll will fail, which is dangerous.
	// To protect against this, when a Worker Deployment has too many versions ineligible for deletion,
	// the controller will stop deploying new workers in order to give the user the opportunity to adjust
	// their sunset policy to avoid this situation before it actually blocks deployment of a new worker
	// version on the server side.
	//
	// MaxDeploymentVersionsIneligibleForDeletion is currently defaulted to 75, which is safe for the default
	// server value of `matching.maxVersionsInDeployment=100`.
	// Users who reduce `matching.maxVersionsInDeployment` in their dynamicconfig should also reduce this value.
	MaxDeploymentVersionsIneligibleForDeletion int32

	// SharedReleaseSettle overrides releaseSettle when set.
	SharedReleaseSettle time.Duration

	// deleteBackoff spaces out DeleteVersion retries per (worker deployment, build ID).
	deleteBackoff     *flowcontrol.Backoff
	deleteBackoffOnce sync.Once

	// queueRouting caches where each TWD's Current version's task queues route
	// (see queueRoutedElsewhere).
	queueRouting queueRoutingCache
	// describeQueueRouting replaces the Temporal describe behind
	// queueRoutedElsewhere when set.
	describeQueueRouting func(ctx context.Context, twd *temporaliov1alpha1.TemporalWorkerDeployment, queue string) ([]queueRouting, error)

	// registration holds each opted-in TWD's controller-side registration of its target build (see
	// registerTargetVersion).
	registration registrationCache
	// renames holds each TWD's source and decision for registering a renamed worker deployment's
	// first version from the versions its TWDs ran under their previous names.
	renames renameCache
	// describeCurrentBuild replaces the Temporal describe behind that source when set.
	describeCurrentBuild func(ctx context.Context, twd *temporaliov1alpha1.TemporalWorkerDeployment, wdn string) (string, error)
	// describeVersionQueues and pollVersionQueue replace the Temporal calls behind
	// registerTargetVersion when set.
	describeVersionQueues func(ctx context.Context, twd *temporaliov1alpha1.TemporalWorkerDeployment, wdn, buildID string) ([]versionQueue, error)
	pollVersionQueue      func(ctx context.Context, twd *temporaliov1alpha1.TemporalWorkerDeployment, wdn, buildID string, q versionQueue) error
	describePollers       func(ctx context.Context, twd *temporaliov1alpha1.TemporalWorkerDeployment, q versionQueue) ([]poller, error)
}

// +kubebuilder:rbac:groups=temporal.io,resources=temporalworkerdeployments,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=temporal.io,resources=temporalworkerdeployments/status,verbs=get;update;patch
// +kubebuilder:rbac:groups=temporal.io,resources=temporalworkerdeployments/finalizers,verbs=update
// +kubebuilder:rbac:groups=temporal.io,resources=temporalconnections,verbs=get;list;watch;update;patch
// +kubebuilder:rbac:groups=temporal.io,resources=temporalconnections/finalizers,verbs=update
// +kubebuilder:rbac:groups=core,resources=namespaces,verbs=get
// +kubebuilder:rbac:groups=core,resources=secrets,verbs=get;list;watch
// +kubebuilder:rbac:groups=apps,resources=deployments,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=apps,resources=deployments/scale,verbs=update
// +kubebuilder:rbac:groups=core,resources=events,verbs=create;patch
// +kubebuilder:rbac:groups=keda.sh,resources=scaledobjects,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=temporal.io,resources=workerresourcetemplates,verbs=get;list;watch;patch;update
// +kubebuilder:rbac:groups=temporal.io,resources=workerresourcetemplates/status,verbs=get;patch;update
// +kubebuilder:rbac:groups=authorization.k8s.io,resources=subjectaccessreviews,verbs=create

// Reconcile is part of the main kubernetes reconciliation loop which aims to
// move the current state of the cluster closer to the desired state.
// The loop runs on a regular interval, or every time one of the watched resources listed above changes.
//
// For more details, check Reconcile and its Result here:
// - https://pkg.go.dev/sigs.k8s.io/controller-runtime@v0.15.0/pkg/reconcile
func (r *TemporalWorkerDeploymentReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	// TODO(Shivam): Monitor if the time taken for a successful reconciliation loop is closing in on 5 minutes. If so, we
	// may need to increase the timeout value.
	ctx, cancel := context.WithTimeout(ctx, 5*time.Minute)
	defer cancel()

	l := log.FromContext(ctx)

	l.V(1).Info("Running Reconcile loop")

	// Fetch the worker deployment
	var workerDeploy temporaliov1alpha1.TemporalWorkerDeployment
	if err := r.Get(ctx, req.NamespacedName, &workerDeploy); err != nil {
		if !apierrors.IsNotFound(err) {
			l.Error(err, "unable to fetch TemporalWorkerDeployment")
			return ctrl.Result{}, err
		}
		// TWD not found: set Ready=False on any WRTs that reference it so users get a
		// clear signal rather than a silent no-op. No requeue for the not-found itself —
		// the next reconcile fires naturally when the TWD is created. If the List or
		// status updates fail (transient API errors), return the error to requeue with backoff.
		return ctrl.Result{}, r.markWRTsTWDNotFound(ctx, req.NamespacedName)
	}

	// Snapshot the persisted status so the final write can be skipped when this
	// reconcile does not change it. The reconciler requeues every ~10s per TWD,
	// so an unconditional Status().Update is a large, avoidable source of
	// apiserver write load (and the SubjectAccessReviews each write triggers).
	originalStatus := *workerDeploy.Status.DeepCopy()

	// Handle deletion: clean up Temporal server-side versioning data before allowing
	// the CRD to be deleted. Without this, stale build ID routing persists in Temporal
	// and prevents unversioned workers from picking up tasks on the same task queue.
	if !workerDeploy.DeletionTimestamp.IsZero() {
		if controllerutil.ContainsFinalizer(&workerDeploy, finalizerName) {
			l.Info("TemporalWorkerDeployment is being deleted, running cleanup")
			if err := r.handleDeletion(ctx, l, &workerDeploy); err != nil {
				// A held teardown is the design working, not a failure: the workers stay up
				// until what is pinned to them finishes or the budget expires.
				if errors.Is(err, errTeardownWaiting) {
					l.Info("teardown held", "reason", err.Error())
					return ctrl.Result{RequeueAfter: 10 * time.Second}, nil
				}
				l.Error(err, "failed to clean up Temporal server-side deployment data, will retry")
				return ctrl.Result{RequeueAfter: 10 * time.Second}, nil
			}

			// Remove our finalizer from the TemporalConnection if no other TWDs reference it.
			if err := r.removeConnectionFinalizerIfUnused(ctx, l, &workerDeploy); err != nil {
				return ctrl.Result{}, err
			}

			// Cleanup succeeded: remove delete-protection and the legacy fork finalizer so
			// K8s can delete the resource.
			controllerutil.RemoveFinalizer(&workerDeploy, finalizerName)
			controllerutil.RemoveFinalizer(&workerDeploy, legacyTWDFinalizer)
			if err := r.Update(ctx, &workerDeploy); err != nil {
				return ctrl.Result{}, err
			}
			l.Info("Temporal server-side cleanup complete, finalizer removed")
		} else if controllerutil.RemoveFinalizer(&workerDeploy, legacyTWDFinalizer) {
			// Object was deleted under the old fork before this upgrade: only the legacy
			// finalizer is present and delete-protection was never added, so upstream cleanup
			// cannot run here (the API server forbids adding a finalizer to a deleting object).
			// Strip the legacy finalizer to release the object for deletion.
			l.Info("released deleting object by stripping orphaned legacy finalizer",
				"finalizer", legacyTWDFinalizer)
			if err := r.Update(ctx, &workerDeploy); err != nil {
				return ctrl.Result{}, err
			}
		}
		return ctrl.Result{}, nil
	}

	// Ensure delete-protection is present and strip the legacy fork finalizer once it is
	// (add-before-strip). Transitional migration off the old fork's finalizer name.
	if changed, stripped := migrateFinalizer(&workerDeploy, legacyTWDFinalizer); changed {
		if stripped {
			l.Info("stripped legacy fork finalizer", "finalizer", legacyTWDFinalizer)
		}
		if err := r.Update(ctx, &workerDeploy); err != nil {
			return ctrl.Result{}, err
		}
	}

	// TODO(jlegrone): Set defaults via webhook rather than manually
	if err := workerDeploy.Default(ctx, &workerDeploy); err != nil {
		l.Error(err, "TemporalWorkerDeployment defaulter failed")
		return ctrl.Result{}, err
	}

	// Fallback validation for spec constraints the CRD schema cannot enforce (rampPercentage
	// ordering, gate input/inputFrom exclusivity). When the optional TWD webhook is disabled
	// these checks would otherwise go unreported; this surfaces them as a condition and event.
	if _, err := workerDeploy.ValidateCreate(ctx, &workerDeploy); err != nil {
		r.recordWarningAndSetBlocked(ctx, &workerDeploy,
			temporaliov1alpha1.ReasonInvalidSpec,
			fmt.Sprintf("Invalid TemporalWorkerDeployment spec: %v", err),
			err.Error())
		return ctrl.Result{}, nil
	}

	// Note: TemporalConnectionRef.Name is validated by webhook due to +kubebuilder:validation:Required

	// Fetch the connection parameters
	var temporalConnection temporaliov1alpha1.TemporalConnection
	if err := r.Get(ctx, types.NamespacedName{
		Name:      workerDeploy.Spec.WorkerOptions.TemporalConnectionRef.Name,
		Namespace: workerDeploy.Namespace,
	}, &temporalConnection); err != nil {
		l.Error(err, "unable to fetch TemporalConnection")
		r.recordWarningAndSetBlocked(ctx, &workerDeploy,
			temporaliov1alpha1.ReasonTemporalConnectionNotFound,
			fmt.Sprintf("Unable to fetch TemporalConnection %q: %v", workerDeploy.Spec.WorkerOptions.TemporalConnectionRef.Name, err),
			fmt.Sprintf("TemporalConnection %q not found: %v", workerDeploy.Spec.WorkerOptions.TemporalConnectionRef.Name, err))
		return ctrl.Result{}, err
	}

	// Ensure our finalizer is on the TemporalConnection so it cannot be deleted
	// while this TWD still references it. This guarantees the connection is available
	// during TWD deletion cleanup.
	if err := r.ensureConnectionFinalizer(ctx, l, &temporalConnection); err != nil {
		return ctrl.Result{}, err
	}

	// Get the Auth Mode and Secret Name
	authMode, secretName, err := resolveAuthSecretName(&temporalConnection)
	if err != nil {
		l.Error(err, "unable to resolve auth secret name")
		r.recordWarningAndSetBlocked(ctx, &workerDeploy,
			temporaliov1alpha1.ReasonAuthSecretInvalid,
			fmt.Sprintf("Unable to resolve auth secret from TemporalConnection %q: %v", temporalConnection.Name, err),
			fmt.Sprintf("Unable to resolve auth secret: %v", err))
		return ctrl.Result{}, err
	}

	// Get or update temporal client for connection
	clientPoolKey := clientpool.ClientPoolKey{
		HostPort:   temporalConnection.Spec.HostPort,
		Namespace:  workerDeploy.Spec.WorkerOptions.TemporalNamespace,
		SecretName: secretName,
		AuthMode:   authMode,
	}
	temporalClient, ok := r.TemporalClientPool.GetSDKClient(clientPoolKey)
	if !ok {
		clientOpts, key, clientAuth, err := r.TemporalClientPool.ParseClientSecret(ctx, secretName, authMode, clientpool.NewClientOptions{
			K8sNamespace:      workerDeploy.Namespace,
			TemporalNamespace: workerDeploy.Spec.WorkerOptions.TemporalNamespace,
			Spec:              temporalConnection.Spec,
			Identity:          getControllerIdentity(),
		})
		if err != nil {
			l.Error(err, "invalid Temporal auth secret")
			r.recordWarningAndSetBlocked(ctx, &workerDeploy,
				temporaliov1alpha1.ReasonAuthSecretInvalid,
				fmt.Sprintf("Invalid Temporal auth secret for %s:%s: %v", temporalConnection.Spec.HostPort, workerDeploy.Spec.WorkerOptions.TemporalNamespace, err),
				fmt.Sprintf("Invalid auth secret: %v", err))
			return ctrl.Result{}, err
		}

		c, err := r.TemporalClientPool.DialAndUpsertClient(*clientOpts, *key, *clientAuth)
		if err != nil {
			l.Error(err, "unable to create TemporalClient")
			r.recordWarningAndSetBlocked(ctx, &workerDeploy,
				temporaliov1alpha1.ReasonTemporalClientCreationFailed,
				fmt.Sprintf("Unable to create Temporal client for %s:%s: %v", temporalConnection.Spec.HostPort, workerDeploy.Spec.WorkerOptions.TemporalNamespace, err),
				fmt.Sprintf("Failed to connect to Temporal: %v", err))
			return ctrl.Result{}, err
		}
		temporalClient = c
	}

	workerDeploymentName := k8s.ComputeWorkerDeploymentName(&workerDeploy)
	targetBuildID := k8s.ComputeBuildID(&workerDeploy)

	// Fetch Kubernetes deployment state
	k8sState, err := k8s.GetDeploymentState(
		ctx,
		r.Client,
		req.Namespace,
		req.Name,
		workerDeploymentName,
	)
	if err != nil {
		return ctrl.Result{}, fmt.Errorf("unable to get Kubernetes deployment state: %w", err)
	}

	// Fetch Temporal worker deployment state
	temporalState, err := temporal.GetWorkerDeploymentState(
		ctx,
		temporalClient,
		workerDeploymentName,
		workerDeploy.Spec.WorkerOptions.TemporalNamespace,
		k8sState.Deployments,
		targetBuildID,
		workerDeploy.Spec.RolloutStrategy.Strategy,
		getControllerIdentity(),
	)
	if err != nil {
		if isAccessDeniedErr(err) {
			r.TemporalClientPool.EvictClient(clientPoolKey)
		}
		var rateLimitErr *serviceerror.ResourceExhausted
		if errors.As(err, &rateLimitErr) {
			r.recordWarningAndSetBlocked(ctx, &workerDeploy,
				temporaliov1alpha1.ReasonTemporalStateFetchFailed,
				fmt.Sprintf("Rate limited fetching Temporal worker deployment state: %v", err),
				fmt.Sprintf("Rate limited by Temporal server: %v", err))
			return ctrl.Result{RequeueAfter: 30 * time.Second}, nil
		}
		r.recordWarningAndSetBlocked(ctx, &workerDeploy,
			temporaliov1alpha1.ReasonTemporalStateFetchFailed,
			fmt.Sprintf("Unable to get Temporal worker deployment state: %v", err),
			fmt.Sprintf("Failed to query Temporal worker deployment state: %v", err))
		return ctrl.Result{}, fmt.Errorf("unable to get Temporal worker deployment state: %w", err)
	}

	// Compute a new status from k8s and temporal state
	status, err := r.generateStatus(ctx, l, temporalClient, req, &workerDeploy, temporalState, k8sState)
	if err != nil {
		return ctrl.Result{}, err
	}
	// Preserve conditions that were set during this reconciliation
	status.Conditions = workerDeploy.Status.Conditions
	workerDeploy.Status = *status

	// TODO(jlegrone): Set defaults via webhook rather than manually
	//                 (defaults were already set above, but have to be set again after status update)
	if err := workerDeploy.Default(ctx, &workerDeploy); err != nil {
		l.Error(err, "TemporalWorkerDeployment defaulter failed")
		return ctrl.Result{}, err
	}

	// Register the target version's task queues before the ScaledObjects and the plan are built: both
	// read the outcome, and its polls must end before the plan can promote the version.
	r.registerTargetVersion(ctx, l, &workerDeploy)

	// Reconcile per-version KEDA ScaledObjects before planning: this labels the
	// child Deployments that have a managed ScaledObject, which getScaleDeployments
	// reads to decide whether to skip .spec.replicas writes (KEDA owns them).
	// Don't block the rest of the reconcile on SO failures - the planner's fallback
	// (writing .spec.replicas on unlabelled Deployments) keeps the system functional.
	if err := r.reconcileScaledObjects(ctx, l, &workerDeploy, temporalConnection.Spec.HostPort); err != nil {
		l.Error(err, "scaled-object reconcile failed; continuing with legacy path")
	}

	// Generate a plan to get to desired spec from current status
	plan, err := r.generatePlan(ctx, l, &workerDeploy, temporalConnection.Spec, temporalState)
	if err != nil {
		r.recordWarningAndSetBlocked(ctx, &workerDeploy,
			ReasonPlanGenerationFailed,
			fmt.Sprintf("Unable to generate reconciliation plan: %v", err),
			fmt.Sprintf("Plan generation failed: %v", err))
		return ctrl.Result{}, err
	}

	// Execute the plan, handling any errors
	if err := r.executePlan(ctx, l, &workerDeploy, temporalClient, plan); err != nil {
		if isAccessDeniedErr(err) {
			r.TemporalClientPool.EvictClient(clientPoolKey)
		}
		r.recordWarningAndSetBlocked(ctx, &workerDeploy,
			ReasonPlanExecutionFailed,
			fmt.Sprintf("Unable to execute reconciliation plan: %v", err),
			fmt.Sprintf("Plan execution failed: %v", err))
		return ctrl.Result{}, err
	}

	// Derive Ready/Progressing from rollout state before the final write.
	r.syncConditions(&workerDeploy)

	// Single status write per reconcile: persists the generated status and
	// conditions set during this loop (Ready, Progressing). Skip the write
	// entirely when nothing changed - the reconciler requeues every ~10s, and
	// writing an identical status each time is pure apiserver churn. DeepEqual
	// is exact, so this never suppresses a real change.
	if !equality.Semantic.DeepEqual(originalStatus, workerDeploy.Status) {
		if err := r.Status().Update(ctx, &workerDeploy); err != nil {
			if apierrors.IsConflict(err) {
				return ctrl.Result{
					Requeue:      true,
					RequeueAfter: time.Second,
				}, nil
			}
			l.Error(err, "unable to update TemporalWorker status")
			return ctrl.Result{}, err
		}
	}

	return ctrl.Result{
		Requeue: true,
		// TODO(jlegrone): Consider increasing this value if the only thing we need to check for is unreachable versions.
		RequeueAfter: 10 * time.Second,
		// For demo purposes only!
		//RequeueAfter: 1 * time.Second,
	}, nil
}

// markWRTsTWDNotFound sets Ready=False/TWDNotFound on all WorkerResourceTemplates that reference
// a TemporalWorkerDeployment that could not be found. This covers the case where the WRT is
// created before the TWD exists, or where the TWD was deleted before the controller set an owner
// reference on the WRT (which would otherwise cause Kubernetes GC to delete the WRT).
// Returns an error if the List or any status update fails so the caller can requeue.
func (r *TemporalWorkerDeploymentReconciler) markWRTsTWDNotFound(ctx context.Context, twd types.NamespacedName) error {
	l := log.FromContext(ctx)
	var wrtList temporaliov1alpha1.WorkerResourceTemplateList
	if err := r.List(ctx, &wrtList,
		client.InNamespace(twd.Namespace),
		client.MatchingFields{wrtWorkerRefKey: twd.Name},
	); err != nil {
		return fmt.Errorf("list WorkerResourceTemplates referencing missing TemporalWorkerDeployment %q: %w", twd.Name, err)
	}
	var errs []error
	for i := range wrtList.Items {
		wrt := &wrtList.Items[i]
		meta.SetStatusCondition(&wrt.Status.Conditions, metav1.Condition{
			Type:               temporaliov1alpha1.ConditionReady,
			Status:             metav1.ConditionFalse,
			Reason:             temporaliov1alpha1.ReasonWRTTWDNotFound,
			Message:            fmt.Sprintf("TemporalWorkerDeployment %q not found", twd.Name),
			ObservedGeneration: wrt.Generation,
		})
		if err := r.Status().Update(ctx, wrt); err != nil {
			l.Error(err, "unable to update WorkerResourceTemplate status for missing TemporalWorkerDeployment", "wrt", wrt.Name, "twd", twd.Name)
			errs = append(errs, fmt.Errorf("update status for WorkerResourceTemplate %s/%s: %w", wrt.Namespace, wrt.Name, err))
		}
	}
	return errors.Join(errs...)
}

// handleDeletion cleans up Temporal server-side deployment versioning data when
// a TemporalWorkerDeployment CRD is deleted. This prevents stale build ID routing
// from blocking unversioned workers on the same task queue.
//
// The cleanup sequence:
//  1. Clear the ramping version (must happen first to avoid a split-traffic window)
//  2. Set the current version to "unversioned" (empty BuildID) so new tasks route to unversioned workers
//  3. Wait, up to spec.sunset.teardownDrainageTimeout, for open pinned executions to
//     finish, then tear down the ScaledObjects and child Deployments
//  4. Delete all registered versions (with SkipDrainage, now that the wait has cleared them)
//  5. Delete the deployment record itself once all versions are gone
//
// When a live sibling TWD shares the Worker Deployment name, steps 1, 2, 4 and 5 are skipped and
// only this TWD's own workers are released (see releaseOwnWorkers). When the server reports no
// Worker Deployment, the TWD holds while any of its versions still exists, since the NotFound is
// then transient, and otherwise releases its own workers.
//
// teardownChildren deletes the TWD's owned ScaledObjects and child Deployments.
// Without this, deletion deadlocks: the children are owner-referenced to the TWD,
// so garbage collection only removes them AFTER the TWD object goes away - which
// the delete-protection finalizer blocks until the Temporal version records are
// deleted - which the server refuses while the children's pods still poll
// ("Version cannot be deleted since it has active pollers"). Observed live on
// every TWD whose children sit at >0 replicas at deletion time: keda-off workers
// (static replicas) and ScaledObjects with minReplicaCount>=1 (the SO survives
// into termination and its HPA fights any manual scale-down, so SOs must be
// deleted before Deployments). Idempotent: repeat calls see empty lists.
func (r *TemporalWorkerDeploymentReconciler) teardownChildren(
	ctx context.Context,
	l logr.Logger,
	workerDeploy *temporaliov1alpha1.TemporalWorkerDeployment,
) error {
	r.queueRouting.forget(workerDeploy.UID)
	r.registration.forget(workerDeploy.UID)
	r.renames.forget(workerDeploy.UID)
	sos, err := r.listOwnedScaledObjects(ctx, workerDeploy)
	if err != nil {
		// A cluster with no KEDA installed has no ScaledObject kind registered, so
		// there is nothing to tear down. Treating that as fatal would fail cleanup
		// on every reconcile, leave the delete-protection finalizer in place and
		// make the TemporalWorkerDeployment permanently undeletable. The rest of
		// the teardown (child Deployments, Temporal-side records) still applies.
		if !meta.IsNoMatchError(err) {
			return fmt.Errorf("unable to list owned ScaledObjects for teardown: %w", err)
		}
		l.Info("ScaledObject kind not registered; skipping ScaledObject teardown")
		sos = nil
	}
	for name, so := range sos {
		l.Info("deleting owned ScaledObject before Temporal cleanup", "name", name)
		if err := r.Delete(ctx, so); err != nil && !apierrors.IsNotFound(err) {
			return fmt.Errorf("unable to delete ScaledObject %s: %w", name, err)
		}
	}

	var childDeploys appsv1.DeploymentList
	if err := r.List(
		ctx,
		&childDeploys,
		client.InNamespace(workerDeploy.Namespace),
		client.MatchingFields{deployOwnerKey: workerDeploy.Name},
	); err != nil {
		return fmt.Errorf("unable to list child deployments for teardown: %w", err)
	}
	for i := range childDeploys.Items {
		d := &childDeploys.Items[i]
		l.Info("deleting child Deployment before Temporal cleanup", "name", d.Name)
		if err := r.Delete(ctx, d); err != nil && !apierrors.IsNotFound(err) {
			return fmt.Errorf("unable to delete child deployment %s: %w", d.Name, err)
		}
	}
	return nil
}

func (r *TemporalWorkerDeploymentReconciler) handleDeletion(
	ctx context.Context,
	l logr.Logger,
	workerDeploy *temporaliov1alpha1.TemporalWorkerDeployment,
) error {
	// Workers are torn down once nothing is pinned to them any more, or once the drainage
	// budget runs out. Past the budget the teardown runs before the Temporal dial, so an
	// unreachable server cannot hold the children hostage - the original ordering, kept as
	// the fallback rather than the default. A shared TWD past its budget first checks for a
	// sibling still switching away from its build, and still releases if the server can't answer.
	disposition := teardownDispositionFor(workerDeploy)
	forceTeardown := disposition != teardownWait

	// A shared Worker Deployment's routing and versions also serve its sibling TWDs, so leave
	// them to the siblings and release only this TWD's workers.
	siblings, listErr := r.siblingTWDs(ctx, workerDeploy)
	shared := listErr == nil && hasLiveSibling(siblings)
	// A shared TWD whose budget ran out still checks whether a sibling is switching away from its
	// build before it lets go (see holdPastBudget), so its teardown waits for that check.
	pastBudget := shared && drainageBudgetExpired(workerDeploy)
	if forceTeardown && !pastBudget {
		if err := r.teardownChildren(ctx, l, workerDeploy); err != nil {
			return err
		}
	}
	if listErr != nil {
		return listErr
	}
	var ownVersions map[string][]sdkclient.WorkerDeploymentVersionSummary
	var err error
	if shared {
		l.Info("Worker Deployment is shared with other TWDs, releasing only this TWD's workers",
			"workerDeploymentName", k8s.ComputeWorkerDeploymentName(workerDeploy))
		if forceTeardown && !pastBudget {
			return nil
		}
		if ownVersions, err = r.ownVersions(ctx, workerDeploy); err != nil {
			return err
		}
		// With no workers left there is nothing for pinned work to run on, so there is nothing to
		// wait for and no reason to depend on the Temporal server.
		if len(ownVersions) == 0 {
			return r.teardownChildren(ctx, l, workerDeploy)
		}
	}

	temporalClient, err := r.temporalClientFor(ctx, workerDeploy)
	if err != nil {
		// Past the budget an unreachable server must not hold the workers.
		if pastBudget {
			l.Info("Past the drainage budget and unable to reach Temporal, releasing this TWD's workers", "error", err.Error())
			return r.teardownChildren(ctx, l, workerDeploy)
		}
		return err
	}

	if shared {
		readRouting := func(ctx context.Context) (sharedRouting, error) {
			resp, err := temporalClient.WorkerDeploymentClient().
				GetHandle(k8s.ComputeWorkerDeploymentName(workerDeploy)).
				Describe(ctx, sdkclient.WorkerDeploymentDescribeOptions{})
			if err != nil {
				// A NotFound can be transient. Only when none of this TWD's versions exist either has
				// the Worker Deployment really never been registered: then it never routed anything
				// and nothing can be pinned to it.
				var notFound *serviceerror.NotFound
				if errors.As(err, &notFound) {
					registered, verr := anyVersionRegistered(ctx, temporalClient, ownVersions)
					if verr != nil {
						return sharedRouting{}, verr
					}
					if !registered {
						return sharedRouting{neverRegistered: true}, nil
					}
				}
				return sharedRouting{}, err
			}
			return routingOf(resp.Info.RoutingConfig), nil
		}
		if pastBudget {
			return r.holdPastBudget(ctx, l, workerDeploy, siblings, ownVersions, readRouting)
		}
		return r.releaseOwnWorkers(ctx, l, temporalClient, workerDeploy, siblings, ownVersions, readRouting)
	}

	workerDeploymentName := k8s.ComputeWorkerDeploymentName(workerDeploy)
	deploymentHandler := temporalClient.WorkerDeploymentClient().GetHandle(workerDeploymentName)

	// Describe the deployment to get current state
	resp, err := deploymentHandler.Describe(ctx, sdkclient.WorkerDeploymentDescribeOptions{})
	if err != nil {
		var notFound *serviceerror.NotFound
		if errors.As(err, &notFound) {
			l.Info("Worker Deployment not found on Temporal server, skipping routing and version cleanup",
				"workerDeploymentName", workerDeploymentName)
			if forceTeardown {
				return nil
			}
			// A NotFound can be transient. A version exists only once its workers have polled, and the
			// server answers for it separately, so while it still knows one of this TWD's versions the
			// TWD holds; a later pass describes again and runs the full cleanup. When it knows none,
			// nothing was ever registered, so nothing can be pinned to these workers.
			versions, err := r.ownVersions(ctx, workerDeploy)
			if err != nil {
				return err
			}
			registered, err := anyVersionRegistered(ctx, temporalClient, versions)
			if err != nil {
				return fmt.Errorf("%w: unable to check whether this TWD's versions exist: %v", errTeardownWaiting, err)
			}
			if registered {
				return fmt.Errorf("%w: Worker Deployment reported not found while its versions exist", errTeardownWaiting)
			}
			return r.teardownChildren(ctx, l, workerDeploy)
		}
		return fmt.Errorf("unable to describe worker deployment: %w", err)
	}

	routingConfig := resp.Info.RoutingConfig

	// Step 1: Clear the ramping version first. This must happen before setting
	// current to unversioned to avoid a window where traffic is split between
	// unversioned workers and the ramping version.
	if routingConfig.RampingVersion != nil {
		l.Info("Clearing ramping version", "buildID", routingConfig.RampingVersion.BuildID)
		if _, err := deploymentHandler.SetRampingVersion(ctx, sdkclient.WorkerDeploymentSetRampingVersionOptions{
			BuildID:    "",
			Percentage: 0,
			Identity:   getControllerIdentity(),
		}); err != nil {
			return fmt.Errorf("unable to clear ramping version: %w", err)
		}
		l.Info("Successfully cleared ramping version")

		// Re-describe to get a fresh ConflictToken after the ramping change.
		resp, err = deploymentHandler.Describe(ctx, sdkclient.WorkerDeploymentDescribeOptions{})
		if err != nil {
			return fmt.Errorf("unable to re-describe worker deployment after clearing ramping version: %w", err)
		}
	} else {
		l.Info("No ramping version set, skipping clear ramping version")
	}

	// Step 2: Set current version to unversioned (empty BuildID) so tasks route to unversioned workers.
	// This is the critical step that unblocks task dispatch.
	redirectedNow := false
	if routingConfig.CurrentVersion != nil {
		l.Info("Setting current version to unversioned", "previousBuildID", routingConfig.CurrentVersion.BuildID)
		if _, err := deploymentHandler.SetCurrentVersion(ctx, sdkclient.WorkerDeploymentSetCurrentVersionOptions{
			BuildID:                 "", // empty = unversioned
			ConflictToken:           resp.ConflictToken,
			Identity:                getControllerIdentity(),
			IgnoreMissingTaskQueues: true,
		}); err != nil {
			return fmt.Errorf("unable to set current version to unversioned: %w", err)
		}
		l.Info("Successfully set current version to unversioned")
		redirectedNow = true
	} else {
		l.Info("No current version set, skipping unversioned redirect")
	}

	// A version stops accruing pinned executions only once the redirect lands, and
	// visibility indexes them asynchronously, so a count taken in the same pass that
	// moved routing cannot include the last few. Defer it to the next pass.
	if redirectedNow && !forceTeardown {
		return fmt.Errorf("%w: waiting for visibility to settle after the unversioned redirect", errTeardownWaiting)
	}

	// Step 3: wait for anything still pinned to these versions to finish, keeping the
	// workers (and the ScaledObjects that wake them from zero) alive while it does.
	// Deleting a version out from under an open pinned execution strands it for good:
	// its tasks route by exact version match, and a task on a base task queue has
	// neither a worker to dispatch it nor a schedule-to-start timeout to expire it.
	if !forceTeardown {
		pinned, err := r.countPinnedExecutions(ctx, l, temporalClient, workerDeploy, workerDeploymentName, resp.Info.VersionSummaries)
		if err != nil {
			// Unknown counts as still-pinned. The budget bounds the wait either way, so a
			// visibility store that is down delays teardown instead of stranding silently.
			return fmt.Errorf("%w: %v", errTeardownWaiting, err)
		}
		if pinned > 0 {
			r.recordTeardownHeld(ctx, l, workerDeploy, pinned)
			return fmt.Errorf("%w: %d open pinned execution(s)", errTeardownWaiting, pinned)
		}

		// Nothing pinned: the workers can go, and the version records with them.
		if err := r.teardownChildren(ctx, l, workerDeploy); err != nil {
			return err
		}
	}

	// Step 4: Delete the version records. SkipDrainage stays on: the gate above reads the
	// same signal drainage is derived from but fresher, since drainage flips to DRAINING
	// the moment routing moves and only clears on a refresh cycle. By here the count is
	// clean or the budget has expired, and the expired path records each version first.
	// A failed delete (e.g. active pollers, cached for minutes after the last poll)
	// returns an error so the reconciler requeues.
	for _, version := range resp.Info.VersionSummaries {
		buildID := version.Version.BuildID
		// Abandoning is the only path that leaves a strand, so it is the only one that
		// records one. The terminate path logs each execution as it ends it.
		if disposition == teardownAbandon {
			r.recordPinnedExecutions(ctx, l, temporalClient, workerDeploy, workerDeploymentName, buildID)
		}
		// End what is still pinned before the version record goes, so nothing is left
		// holding a task that can never be dispatched. Returning the error requeues:
		// deleting the version after a failed terminate would recreate the hang this
		// exists to prevent.
		if disposition == teardownTerminate {
			if err := r.terminatePinnedExecutions(ctx, l, temporalClient, workerDeploy, workerDeploymentName, buildID); err != nil {
				return err
			}
		}
		l.Info("Deleting worker deployment version", "buildID", buildID)
		if _, err := deploymentHandler.DeleteVersion(ctx, sdkclient.WorkerDeploymentDeleteVersionOptions{
			BuildID:      buildID,
			SkipDrainage: true,
			Identity:     getControllerIdentity(),
		}); err != nil {
			return fmt.Errorf("unable to delete version %s (will retry): %w", buildID, err)
		}
	}

	// Step 5: Delete the deployment itself. This only succeeds if all versions are gone.
	l.Info("Attempting to delete worker deployment from Temporal server", "name", workerDeploymentName)
	if _, err := temporalClient.WorkerDeploymentClient().Delete(ctx, sdkclient.WorkerDeploymentDeleteOptions{
		Name:     workerDeploymentName,
		Identity: getControllerIdentity(),
	}); err != nil {
		return fmt.Errorf("unable to delete worker deployment %s (will retry): %w", workerDeploymentName, err)
	}

	return nil
}

// releaseSettle is how long a TWD leaving a shared Worker Deployment keeps its workers, after its
// deletion and after the last routing change, before trusting a count of zero pinned executions:
// an execution pinned just before either is not visible to the count until visibility indexes it.
// It matches the grace the server itself allows visibility before it trusts a drained version.
const releaseSettle = 3 * time.Minute

func (r *TemporalWorkerDeploymentReconciler) sharedReleaseSettle() time.Duration {
	if r.SharedReleaseSettle > 0 {
		return r.SharedReleaseSettle
	}
	return releaseSettle
}

// siblingTWDs returns the other TWDs in the same namespace that use the same Temporal Worker Deployment.
func (r *TemporalWorkerDeploymentReconciler) siblingTWDs(
	ctx context.Context,
	workerDeploy *temporaliov1alpha1.TemporalWorkerDeployment,
) ([]*temporaliov1alpha1.TemporalWorkerDeployment, error) {
	var twds temporaliov1alpha1.TemporalWorkerDeploymentList
	if err := r.List(ctx, &twds, client.InNamespace(workerDeploy.Namespace)); err != nil {
		return nil, fmt.Errorf("unable to list TemporalWorkerDeployments: %w", err)
	}
	name := k8s.ComputeWorkerDeploymentName(workerDeploy)
	var siblings []*temporaliov1alpha1.TemporalWorkerDeployment
	for i := range twds.Items {
		other := &twds.Items[i]
		if other.UID == workerDeploy.UID {
			continue
		}
		if other.Spec.WorkerOptions.TemporalNamespace == workerDeploy.Spec.WorkerOptions.TemporalNamespace &&
			k8s.ComputeWorkerDeploymentName(other) == name {
			siblings = append(siblings, other)
		}
	}
	return siblings, nil
}

// hasLiveSibling reports whether any of these siblings is not being deleted.
func hasLiveSibling(siblings []*temporaliov1alpha1.TemporalWorkerDeployment) bool {
	for _, other := range siblings {
		if other.DeletionTimestamp.IsZero() {
			return true
		}
	}
	return false
}

// ignoreMissingTaskQueuesFor reports whether promoting buildID may skip the server's check for task
// queues the current version has and buildID lacks. That holds only while a sibling TWD is being
// deleted, since its queues are then missing on purpose, and only once every live TWD on the Worker
// Deployment, this one included, targets buildID with its Deployment for it available and the queues
// its spec declares polled on buildID. The version's status is shared by every TWD on the Worker
// Deployment, and a Deployment is available before its workers poll, so only the version's queues
// show that a TWD's own workers have reached it; without that, the skipped check could drop a live
// pool's queue. The queues are read from the server, of every type, since a pool may only run
// activities. A TWD that declares no queue cannot be checked, as for a gated rollout.
func (r *TemporalWorkerDeploymentReconciler) ignoreMissingTaskQueuesFor(
	ctx context.Context,
	workerDeploy *temporaliov1alpha1.TemporalWorkerDeployment,
	deploymentHandler sdkclient.WorkerDeploymentHandle,
	buildID string,
) (bool, error) {
	siblings, err := r.siblingTWDs(ctx, workerDeploy)
	if err != nil {
		return false, err
	}
	deleting := false
	expected := planner.ExpectedGateQueues(&workerDeploy.Spec)
	for _, other := range siblings {
		if !other.DeletionTimestamp.IsZero() {
			deleting = true
			continue
		}
		target := other.Status.TargetVersion
		if target.BuildID != buildID || target.HealthySince == nil ||
			target.Status == "" || target.Status == temporaliov1alpha1.VersionStatusNotRegistered {
			return false, nil
		}
		expected = append(expected, planner.ExpectedGateQueues(&other.Spec)...)
	}
	if !deleting || len(expected) == 0 {
		return deleting, nil
	}
	desc, err := deploymentHandler.DescribeVersion(ctx, sdkclient.WorkerDeploymentDescribeVersionOptions{BuildID: buildID})
	if err != nil {
		// Without the version's queues, keep the server's check; it refuses only if a queue is missing.
		return false, nil
	}
	polled := map[string]bool{}
	for _, tq := range desc.Info.TaskQueuesInfos {
		polled[tq.Name] = true
	}
	for _, q := range expected {
		if !polled[q] {
			return false, nil
		}
	}
	return true, nil
}

// ownVersions returns the Worker Deployment versions this TWD's own workers poll, grouped by
// Worker Deployment name. They come from its child Deployments rather than the server, so a
// transient describe failure cannot release workers that pinned work still needs.
func (r *TemporalWorkerDeploymentReconciler) ownVersions(
	ctx context.Context,
	workerDeploy *temporaliov1alpha1.TemporalWorkerDeployment,
) (map[string][]sdkclient.WorkerDeploymentVersionSummary, error) {
	var children appsv1.DeploymentList
	if err := r.List(ctx, &children, client.InNamespace(workerDeploy.Namespace),
		client.MatchingFields{deployOwnerKey: workerDeploy.Name}); err != nil {
		return nil, fmt.Errorf("unable to list child deployments: %w", err)
	}
	fallbackName := k8s.ComputeWorkerDeploymentName(workerDeploy)
	versions := map[string][]sdkclient.WorkerDeploymentVersionSummary{}
	seen := map[sdkworker.WorkerDeploymentVersion]bool{}
	for i := range children.Items {
		v := sdkworker.WorkerDeploymentVersion{
			DeploymentName: k8s.WorkerDeploymentNameFromDeployment(&children.Items[i]),
			BuildID:        children.Items[i].Labels[k8s.BuildIDLabel],
		}
		if v.DeploymentName == "" {
			v.DeploymentName = fallbackName
		}
		if v.BuildID == "" || seen[v] {
			continue
		}
		seen[v] = true
		versions[v.DeploymentName] = append(versions[v.DeploymentName], sdkclient.WorkerDeploymentVersionSummary{Version: v})
	}
	return versions, nil
}

// sharedRouting is what a shared Worker Deployment's routing says about new executions: the builds
// they pin to (current and ramping), and when that last changed. neverRegistered means the server
// knows neither the Worker Deployment nor any of this TWD's versions.
type sharedRouting struct {
	builds          []string
	changed         time.Time
	neverRegistered bool
}

func routingOf(rc sdkclient.WorkerDeploymentRoutingConfig) sharedRouting {
	var sr sharedRouting
	if rc.CurrentVersion != nil {
		sr.builds = append(sr.builds, rc.CurrentVersion.BuildID)
	}
	if rc.RampingVersion != nil {
		sr.builds = append(sr.builds, rc.RampingVersion.BuildID)
	}
	sr.changed = rc.CurrentVersionChangedTime
	if rc.RampingVersionChangedTime.After(sr.changed) {
		sr.changed = rc.RampingVersionChangedTime
	}
	return sr
}

// anyVersionRegistered reports whether the server knows any of these versions. The server answers
// for a version from the version's own record, apart from the Worker Deployment's, so it tells a
// transient NotFound for the Worker Deployment from one that has never been registered.
func anyVersionRegistered(
	ctx context.Context,
	c sdkclient.Client,
	versions map[string][]sdkclient.WorkerDeploymentVersionSummary,
) (bool, error) {
	for name, vs := range versions {
		handle := c.WorkerDeploymentClient().GetHandle(name)
		for _, v := range vs {
			_, err := handle.DescribeVersion(ctx, sdkclient.WorkerDeploymentDescribeVersionOptions{BuildID: v.Version.BuildID})
			if err == nil {
				return true, nil
			}
			var notFound *serviceerror.NotFound
			if !errors.As(err, &notFound) {
				return false, err
			}
		}
	}
	return false, nil
}

// releaseOwnWorkers waits for executions pinned to the versions this TWD's own workers
// poll, and for any sibling still switching away from those versions, then deletes only
// those workers. An execution is only counted once its first workflow
// task pins it and visibility indexes it, so a count of zero is trusted only once the settle has
// passed since both the deletion and the last routing change. The routing is read from the server
// on each pass, never from a sibling's status: that status is rebuilt from the same describe, and a
// transient NotFound leaves it without a current version.
func (r *TemporalWorkerDeploymentReconciler) releaseOwnWorkers(
	ctx context.Context,
	l logr.Logger,
	c pinnedExecutionQuerier,
	workerDeploy *temporaliov1alpha1.TemporalWorkerDeployment,
	siblings []*temporaliov1alpha1.TemporalWorkerDeployment,
	versions map[string][]sdkclient.WorkerDeploymentVersionSummary,
	readRouting func(context.Context) (sharedRouting, error),
) error {
	var pinned int64
	for name, vs := range versions {
		n, err := r.countPinnedExecutions(ctx, l, c, workerDeploy, name, vs)
		if err != nil {
			return fmt.Errorf("%w: %v", errTeardownWaiting, err)
		}
		pinned += n
	}
	if pinned > 0 {
		r.recordTeardownHeld(ctx, l, workerDeploy, pinned)
		return fmt.Errorf("%w: %d open pinned execution(s)", errTeardownWaiting, pinned)
	}
	routing, err := readRouting(ctx)
	if err != nil {
		return fmt.Errorf("%w: unable to read the Worker Deployment's routing: %v", errTeardownWaiting, err)
	}
	if routing.neverRegistered {
		return r.teardownChildren(ctx, l, workerDeploy)
	}
	if siblingSwitchPending(siblings, versions, routing.builds) {
		return fmt.Errorf("%w: a sibling TWD has not yet switched away from this TWD's build", errTeardownWaiting)
	}
	settleFrom := workerDeploy.DeletionTimestamp.Time
	if routing.changed.After(settleFrom) {
		settleFrom = routing.changed
	}
	if time.Since(settleFrom) < r.sharedReleaseSettle() {
		return fmt.Errorf("%w: waiting for executions pinned before the deletion or the last routing change to be counted", errTeardownWaiting)
	}
	return r.teardownChildren(ctx, l, workerDeploy)
}

// temporalClientFor returns a Temporal client for the TWD's TemporalConnection.
func (r *TemporalWorkerDeploymentReconciler) temporalClientFor(
	ctx context.Context,
	workerDeploy *temporaliov1alpha1.TemporalWorkerDeployment,
) (sdkclient.Client, error) {
	// The TemporalConnection is guaranteed to exist because we hold a finalizer on it
	// that prevents deletion while any TWD references it.
	var temporalConnection temporaliov1alpha1.TemporalConnection
	if err := r.Get(ctx, types.NamespacedName{
		Name:      workerDeploy.Spec.WorkerOptions.TemporalConnectionRef.Name,
		Namespace: workerDeploy.Namespace,
	}, &temporalConnection); err != nil {
		return nil, fmt.Errorf("unable to fetch TemporalConnection: %w", err)
	}

	authMode, secretName, err := resolveAuthSecretName(&temporalConnection)
	if err != nil {
		return nil, fmt.Errorf("unable to resolve auth secret name: %w", err)
	}

	temporalClient, ok := r.TemporalClientPool.GetSDKClient(clientpool.ClientPoolKey{
		HostPort:   temporalConnection.Spec.HostPort,
		Namespace:  workerDeploy.Spec.WorkerOptions.TemporalNamespace,
		SecretName: secretName,
		AuthMode:   authMode,
	})
	if !ok {
		clientOpts, key, clientAuth, err := r.TemporalClientPool.ParseClientSecret(ctx, secretName, authMode, clientpool.NewClientOptions{
			K8sNamespace:      workerDeploy.Namespace,
			TemporalNamespace: workerDeploy.Spec.WorkerOptions.TemporalNamespace,
			Spec:              temporalConnection.Spec,
			Identity:          getControllerIdentity(),
		})
		if err != nil {
			return nil, fmt.Errorf("unable to parse Temporal auth secret: %w", err)
		}
		c, err := r.TemporalClientPool.DialAndUpsertClient(*clientOpts, *key, *clientAuth)
		if err != nil {
			return nil, fmt.Errorf("unable to create TemporalClient: %w", err)
		}
		temporalClient = c
	}
	return temporalClient, nil
}

// drainageBudgetExpired reports whether the TWD had a drainage budget and it has run out.
func drainageBudgetExpired(workerDeploy *temporaliov1alpha1.TemporalWorkerDeployment) bool {
	timeout := workerDeploy.Spec.SunsetStrategy.TeardownDrainageTimeout
	deletedAt := workerDeploy.DeletionTimestamp
	return timeout != nil && timeout.Duration > 0 && deletedAt != nil && !deletedAt.IsZero() &&
		time.Since(deletedAt.Time) >= timeout.Duration
}

// holdPastBudget decides a shared TWD's teardown once its drainage budget has run out. The budget
// ends the wait for pinned executions, but not the wait for a sibling still switching away from this
// TWD's build: released then, the old build stays current with nothing polling this TWD's queue, and
// once this TWD is gone the switch no longer skips that queue, so the server refuses it for good.
// So it holds while that switch is pending, and while the server answers NotFound although this
// TWD's versions exist. Any other failure to read the routing releases, so an unreachable server
// cannot hold the workers past the budget.
func (r *TemporalWorkerDeploymentReconciler) holdPastBudget(
	ctx context.Context,
	l logr.Logger,
	workerDeploy *temporaliov1alpha1.TemporalWorkerDeployment,
	siblings []*temporaliov1alpha1.TemporalWorkerDeployment,
	versions map[string][]sdkclient.WorkerDeploymentVersionSummary,
	readRouting func(context.Context) (sharedRouting, error),
) error {
	routing, err := readRouting(ctx)
	if err != nil {
		var notFound *serviceerror.NotFound
		if errors.As(err, &notFound) {
			return fmt.Errorf("%w: past the drainage budget, and the Worker Deployment was reported not found while its versions exist", errTeardownWaiting)
		}
		l.Info("Past the drainage budget and unable to read the Worker Deployment's routing, releasing this TWD's workers", "error", err.Error())
		return r.teardownChildren(ctx, l, workerDeploy)
	}
	if !routing.neverRegistered && siblingSwitchPending(siblings, versions, routing.builds) {
		return fmt.Errorf("%w: past the drainage budget, but a sibling TWD has not yet switched away from this TWD's build", errTeardownWaiting)
	}
	return r.teardownChildren(ctx, l, workerDeploy)
}

// siblingSwitchPending reports whether the routing still sends new executions to one of these
// builds while a live sibling TWD targets another. Until that sibling switches, new executions keep
// pinning to the build and may need this TWD's workers; its switch also only skips the removed
// queues while this TWD is still being deleted. The sibling's target comes from its spec, which
// the server's answers cannot blank.
func siblingSwitchPending(
	siblings []*temporaliov1alpha1.TemporalWorkerDeployment,
	versions map[string][]sdkclient.WorkerDeploymentVersionSummary,
	routed []string,
) bool {
	own := map[string]bool{}
	for _, vs := range versions {
		for _, v := range vs {
			own[v.Version.BuildID] = true
		}
	}
	var routedOwn []string
	for _, b := range routed {
		if own[b] {
			routedOwn = append(routedOwn, b)
		}
	}
	if len(routedOwn) == 0 {
		return false
	}
	for _, other := range siblings {
		if !other.DeletionTimestamp.IsZero() {
			continue
		}
		target := k8s.ComputeBuildID(other)
		for _, b := range routedOwn {
			if target != b {
				return true
			}
		}
	}
	return false
}

// errTeardownWaiting marks a teardown that is deliberately incomplete: the TWD still
// has work pinned to it, or routing moved too recently to count. Reconcile requeues on
// it without logging a failure, since nothing has gone wrong.
var errTeardownWaiting = errors.New("teardown waiting")

// teardownDisposition is what this pass is allowed to do about executions still
// pinned to the versions being deleted.
type teardownDisposition int

const (
	// teardownWait keeps the workers (and their ScaledObjects) alive so pinned
	// executions can finish.
	teardownWait teardownDisposition = iota
	// teardownTerminate ends whatever is still open, because the workers are going
	// anyway and an execution pinned to a deleted version hangs forever otherwise.
	teardownTerminate
	// teardownAbandon deletes without waiting and without terminating: the behaviour
	// from before this wait existed. Reached only when no budget is configured, so a
	// controller running ahead of its CRD changes nothing.
	teardownAbandon
)

// teardownDispositionFor decides which of the three applies. The deadline is derived
// from deletionTimestamp rather than tracked in status, so it survives a controller
// restart and cannot drift.
//
// An unset timeout means the CRD predates this feature: abandon, exactly as before. A
// zero timeout is an explicit "don't wait": terminate immediately and tear down.
func teardownDispositionFor(workerDeploy *temporaliov1alpha1.TemporalWorkerDeployment) teardownDisposition {
	timeout := workerDeploy.Spec.SunsetStrategy.TeardownDrainageTimeout
	if timeout == nil {
		return teardownAbandon
	}
	if timeout.Duration <= 0 {
		return teardownTerminate
	}
	deletedAt := workerDeploy.DeletionTimestamp
	if deletedAt == nil || deletedAt.IsZero() {
		return teardownAbandon
	}
	if time.Since(deletedAt.Time) >= timeout.Duration {
		return teardownTerminate
	}
	return teardownWait
}

// terminatePinnedExecutions ends every open execution pinned to buildID. Called only
// when the workers are being removed regardless: a pinned execution whose version is
// gone has no worker to dispatch its tasks and no schedule-to-start timeout to expire
// them, so terminating is what turns a permanent silent hang into a closed workflow
// that shows up as terminated, can be alerted on, and can be retried.
//
// Terminate rather than cancel: cancellation has to be processed by a worker, and by
// here the workers are already down. The cost is that no compensation logic runs, so
// whatever the execution had half-written in the data plane stays half-written - the
// same as today, where it stays half-written forever with the workflow still open.
func (r *TemporalWorkerDeploymentReconciler) terminatePinnedExecutions(
	ctx context.Context,
	l logr.Logger,
	c pinnedExecutionTerminator,
	workerDeploy *temporaliov1alpha1.TemporalWorkerDeployment,
	deploymentName, buildID string,
) error {
	ns := workerDeploy.Spec.WorkerOptions.TemporalNamespace
	query := pinnedExecutionQuery(deploymentName, buildID)
	reason := fmt.Sprintf(
		"TemporalWorkerDeployment %s/%s deleted; workers for version %s:%s removed after the teardown drainage budget expired",
		workerDeploy.Namespace, workerDeploy.Name, deploymentName, buildID)

	var terminated int
	var nextPage []byte
	for {
		resp, err := c.ListWorkflow(ctx, &workflowservice.ListWorkflowExecutionsRequest{
			Namespace:     ns,
			Query:         query,
			NextPageToken: nextPage,
		})
		if err != nil {
			return fmt.Errorf("unable to list pinned executions on version %s: %w", buildID, err)
		}
		for _, e := range resp.GetExecutions() {
			id := e.GetExecution().GetWorkflowId()
			runID := e.GetExecution().GetRunId()
			if err := c.TerminateWorkflow(ctx, id, runID, reason); err != nil {
				// Already closed between the list and the terminate: nothing to end.
				var notFound *serviceerror.NotFound
				if errors.As(err, &notFound) {
					continue
				}
				return fmt.Errorf("unable to terminate pinned execution %s: %w", id, err)
			}
			l.Info("terminated execution pinned to a version being deleted",
				"workflowID", id, "runID", runID, "buildID", buildID)
			terminated++
		}
		nextPage = resp.GetNextPageToken()
		if len(nextPage) == 0 {
			break
		}
	}

	if terminated > 0 {
		r.Recorder.Eventf(workerDeploy, corev1.EventTypeWarning, ReasonPinnedExecutionsTerminated,
			"Terminated %d open pinned execution(s) on version %s; its workers are being removed. Query: %s",
			terminated, buildID, query)
	}
	return nil
}

// countPinnedExecutions totals the open executions pinned to any of the given versions.
// An error means the total is unknown, never that it is zero.
func (r *TemporalWorkerDeploymentReconciler) countPinnedExecutions(
	ctx context.Context,
	l logr.Logger,
	c pinnedExecutionQuerier,
	workerDeploy *temporaliov1alpha1.TemporalWorkerDeployment,
	deploymentName string,
	versions []sdkclient.WorkerDeploymentVersionSummary,
) (int64, error) {
	var total int64
	for _, version := range versions {
		buildID := version.Version.BuildID
		query := pinnedExecutionQuery(deploymentName, buildID)
		resp, err := c.CountWorkflow(ctx, &workflowservice.CountWorkflowExecutionsRequest{
			Namespace: workerDeploy.Spec.WorkerOptions.TemporalNamespace,
			Query:     query,
		})
		if err != nil {
			r.Recorder.Eventf(workerDeploy, corev1.EventTypeWarning, ReasonPinnedExecutionCheckFailed,
				"Could not check version %s for open pinned executions: %v", buildID, err)
			return 0, fmt.Errorf("unable to count pinned executions on version %s: %w", buildID, err)
		}
		if n := resp.GetCount(); n > 0 {
			l.Info("version still has open pinned executions, holding teardown",
				"buildID", buildID, "pinnedExecutions", n, "query", query)
			total += n
		}
	}
	return total, nil
}

// recordTeardownHeld makes the wait legible from outside. A TWD that sits in
// Terminating with no explanation reads as a wedged finalizer, which is what the
// operator would otherwise start debugging. Emitted once per transition, not once per
// requeue, so a long wait does not flood the event stream.
func (r *TemporalWorkerDeploymentReconciler) recordTeardownHeld(
	ctx context.Context,
	l logr.Logger,
	workerDeploy *temporaliov1alpha1.TemporalWorkerDeployment,
	pinned int64,
) {
	msg := fmt.Sprintf("Waiting for %d open pinned execution(s) to finish before tearing down workers", pinned)
	changed := meta.SetStatusCondition(&workerDeploy.Status.Conditions, metav1.Condition{
		Type:               temporaliov1alpha1.ConditionReady,
		Status:             metav1.ConditionFalse,
		ObservedGeneration: workerDeploy.Generation,
		Reason:             ReasonTeardownDrainingPinnedExecutions,
		Message:            msg,
	})
	if !changed {
		return
	}
	r.Recorder.Eventf(workerDeploy, corev1.EventTypeNormal, ReasonTeardownDrainingPinnedExecutions, "%s", msg)
	if err := r.Status().Update(ctx, workerDeploy); err != nil {
		// The condition is a convenience; the log line above is the record that matters.
		l.V(1).Info("unable to record teardown-held condition", "error", err)
	}
}

// pinnedExecutionQuery matches open executions pinned to one deployment version.
func pinnedExecutionQuery(deploymentName, buildID string) string {
	return fmt.Sprintf(
		`ExecutionStatus="Running" AND TemporalWorkerDeploymentVersion="%s:%s"`,
		deploymentName, buildID,
	)
}

// pinnedExecutionQuerier is the subset of the Temporal client used to find open
// workflows pinned to a version. Narrowed so the check is testable without a server.
type pinnedExecutionQuerier interface {
	CountWorkflow(context.Context, *workflowservice.CountWorkflowExecutionsRequest) (*workflowservice.CountWorkflowExecutionsResponse, error)
	ListWorkflow(context.Context, *workflowservice.ListWorkflowExecutionsRequest) (*workflowservice.ListWorkflowExecutionsResponse, error)
}

// pinnedExecutionTerminator adds the one write the teardown makes to workflow state.
type pinnedExecutionTerminator interface {
	pinnedExecutionQuerier
	TerminateWorkflow(ctx context.Context, workflowID, runID, reason string, details ...interface{}) error
}

// strandedSampleLimit caps the workflow IDs recorded per version. The full set is
// recoverable by re-running the logged query; the sample exists so an operator has
// something to act on without that round trip.
const strandedSampleLimit = 20

// recordPinnedExecutions records any open executions pinned to buildID before it is
// force-deleted. Their workflow tasks route by exact version match and a task on a
// base task queue has no schedule-to-start timeout, so once the version is gone
// nothing dispatches them again and nothing expires them. The delete still proceeds
// (blocking teardown would hold the TWD in Terminating for as long as the longest
// pinned workflow runs), but it no longer proceeds silently.
//
// The log line is the durable record: this runs inside the finalizer, so the TWD is
// deleted moments later and any status condition written here would go with it.
func (r *TemporalWorkerDeploymentReconciler) recordPinnedExecutions(
	ctx context.Context,
	l logr.Logger,
	c pinnedExecutionQuerier,
	workerDeploy *temporaliov1alpha1.TemporalWorkerDeployment,
	deploymentName, buildID string,
) {
	ns := workerDeploy.Spec.WorkerOptions.TemporalNamespace
	query := pinnedExecutionQuery(deploymentName, buildID)

	countResp, err := c.CountWorkflow(ctx, &workflowservice.CountWorkflowExecutionsRequest{
		Namespace: ns,
		Query:     query,
	})
	if err != nil {
		l.Error(err, "unable to check for pinned executions before force-deleting version, proceeding",
			"buildID", buildID, "query", query)
		r.Recorder.Eventf(workerDeploy, corev1.EventTypeWarning, ReasonPinnedExecutionCheckFailed,
			"Could not check version %s for open pinned executions before force-deleting it: %v",
			buildID, err)
		return
	}
	if countResp.GetCount() == 0 {
		return
	}

	ids := listPinnedExecutionIDs(ctx, l, c, ns, query)
	l.Info("force-deleting worker deployment version with open pinned executions",
		"buildID", buildID,
		"pinnedExecutions", countResp.GetCount(),
		"workflowIDs", ids,
		"query", query)
	r.Recorder.Eventf(workerDeploy, corev1.EventTypeWarning, ReasonPinnedExecutionsStranded,
		"Force-deleting version %s with %d open pinned execution(s). They will not make progress until re-pinned to a live version. Sampled %d: %s",
		buildID, countResp.GetCount(), len(ids), strings.Join(ids, ", "))
}

// listPinnedExecutionIDs samples the workflow IDs matching query. A failure here
// costs the sample, not the count, so it is logged and swallowed.
func listPinnedExecutionIDs(
	ctx context.Context,
	l logr.Logger,
	c pinnedExecutionQuerier,
	ns, query string,
) []string {
	resp, err := c.ListWorkflow(ctx, &workflowservice.ListWorkflowExecutionsRequest{
		Namespace: ns,
		PageSize:  strandedSampleLimit,
		Query:     query,
	})
	if err != nil {
		l.Error(err, "unable to sample pinned execution IDs, count is still recorded", "query", query)
		return nil
	}
	ids := make([]string, 0, len(resp.GetExecutions()))
	for _, e := range resp.GetExecutions() {
		ids = append(ids, e.GetExecution().GetWorkflowId())
	}
	return ids
}

// setCondition sets a condition on the TemporalWorkerDeployment status.
func (r *TemporalWorkerDeploymentReconciler) setCondition(
	workerDeploy *temporaliov1alpha1.TemporalWorkerDeployment,
	conditionType string,
	status metav1.ConditionStatus,
	reason, message string,
) {
	meta.SetStatusCondition(&workerDeploy.Status.Conditions, metav1.Condition{
		Type:               conditionType,
		Status:             status,
		ObservedGeneration: workerDeploy.Generation,
		Reason:             reason,
		Message:            message,
	})
}

// syncConditions sets Ready and Progressing based on the current rollout state.
// It must be called at the end of a successful reconcile (no errors) so that
// Progressing/Ready reflect the latest Temporal version status.
func (r *TemporalWorkerDeploymentReconciler) syncConditions(twd *temporaliov1alpha1.TemporalWorkerDeployment) {
	// Deprecated: set TemporalConnectionHealthy=True on all successful reconciles for v1.3.x compat.
	r.setCondition(twd, temporaliov1alpha1.ConditionTemporalConnectionHealthy, //nolint:staticcheck // backward compat
		metav1.ConditionTrue, temporaliov1alpha1.ReasonTemporalConnectionHealthy, //nolint:staticcheck // backward compat
		"TemporalConnection is healthy and auth secret is resolved")

	switch twd.Status.TargetVersion.Status {
	case temporaliov1alpha1.VersionStatusCurrent:
		r.setCondition(twd, temporaliov1alpha1.ConditionReady,
			metav1.ConditionTrue, temporaliov1alpha1.ReasonRolloutComplete,
			fmt.Sprintf("Rollout complete for buildID %s", twd.Status.TargetVersion.BuildID))
		r.setCondition(twd, temporaliov1alpha1.ConditionProgressing,
			metav1.ConditionFalse, temporaliov1alpha1.ReasonRolloutComplete,
			fmt.Sprintf("Target version %s is current", twd.Status.TargetVersion.BuildID))
		// Deprecated: set RolloutComplete=True for v1.3.x compat.
		r.setCondition(twd, temporaliov1alpha1.ConditionRolloutComplete, //nolint:staticcheck // backward compat
			metav1.ConditionTrue, temporaliov1alpha1.ReasonRolloutComplete,
			fmt.Sprintf("Rollout complete for buildID %s", twd.Status.TargetVersion.BuildID))
	case temporaliov1alpha1.VersionStatusRamping:
		r.setCondition(twd, temporaliov1alpha1.ConditionReady,
			metav1.ConditionFalse, temporaliov1alpha1.ReasonRamping,
			fmt.Sprintf("Target version %s is ramping", twd.Status.TargetVersion.BuildID))
		r.setCondition(twd, temporaliov1alpha1.ConditionProgressing,
			metav1.ConditionTrue, temporaliov1alpha1.ReasonRamping,
			fmt.Sprintf("Target version %s is receiving a percentage of new workflows", twd.Status.TargetVersion.BuildID))
	case temporaliov1alpha1.VersionStatusInactive:
		r.setCondition(twd, temporaliov1alpha1.ConditionReady,
			metav1.ConditionFalse, temporaliov1alpha1.ReasonWaitingForPromotion,
			fmt.Sprintf("Target version %s is registered but not yet promoted", twd.Status.TargetVersion.BuildID))
		r.setCondition(twd, temporaliov1alpha1.ConditionProgressing,
			metav1.ConditionTrue, temporaliov1alpha1.ReasonWaitingForPromotion,
			fmt.Sprintf("Target version %s is waiting for promotion to current", twd.Status.TargetVersion.BuildID))
	default: // NotRegistered or unset: workers have not started polling yet
		r.setCondition(twd, temporaliov1alpha1.ConditionReady,
			metav1.ConditionFalse, temporaliov1alpha1.ReasonWaitingForPollers,
			fmt.Sprintf("Target version %s is not yet registered with Temporal", twd.Status.TargetVersion.BuildID))
		r.setCondition(twd, temporaliov1alpha1.ConditionProgressing,
			metav1.ConditionTrue, temporaliov1alpha1.ReasonWaitingForPollers,
			fmt.Sprintf("Waiting for workers with buildID %s to start polling", twd.Status.TargetVersion.BuildID))
	}
}

// recordWarningAndSetBlocked emits a warning event, sets Progressing=False and Ready=False
// with the given reason, and persists the status immediately. Called on all error paths that
// block reconciliation progress.
func (r *TemporalWorkerDeploymentReconciler) recordWarningAndSetBlocked(
	ctx context.Context,
	workerDeploy *temporaliov1alpha1.TemporalWorkerDeployment,
	reason string,
	eventMessage string,
	conditionMessage string,
) {
	r.Recorder.Eventf(workerDeploy, corev1.EventTypeWarning, reason, eventMessage)
	r.setCondition(workerDeploy, temporaliov1alpha1.ConditionProgressing, metav1.ConditionFalse, reason, conditionMessage)
	r.setCondition(workerDeploy, temporaliov1alpha1.ConditionReady, metav1.ConditionFalse, reason, conditionMessage)
	// Deprecated: set TemporalConnectionHealthy=False for v1.3.x compat, but only for
	// reasons that actually indicate connection/auth issues. Plan generation and execution
	// failures are unrelated to connection health and should not trigger this condition.
	switch reason {
	case temporaliov1alpha1.ReasonTemporalConnectionNotFound,
		temporaliov1alpha1.ReasonAuthSecretInvalid,
		temporaliov1alpha1.ReasonTemporalClientCreationFailed,
		temporaliov1alpha1.ReasonTemporalStateFetchFailed:
		r.setCondition(workerDeploy, temporaliov1alpha1.ConditionTemporalConnectionHealthy, metav1.ConditionFalse, reason, conditionMessage) //nolint:staticcheck // backward compat
	}
	_ = r.Status().Update(ctx, workerDeploy)
}

// migrateFinalizer ensures finalizerName is present on obj and, once it is, strips the given
// legacy fork finalizer. It enforces add-before-strip (obj is never left without a cleanup
// finalizer while deletable) and never adds a finalizer to an object being deleted (the API
// server rejects that). Returns whether obj changed and whether a legacy finalizer was
// stripped (for logging). Transitional: remove with the legacy* constants once migrated.
func migrateFinalizer(obj client.Object, legacy string) (changed, strippedLegacy bool) {
	if obj.GetDeletionTimestamp().IsZero() {
		changed = controllerutil.AddFinalizer(obj, finalizerName)
	}
	if controllerutil.ContainsFinalizer(obj, finalizerName) {
		strippedLegacy = controllerutil.RemoveFinalizer(obj, legacy)
	}
	return changed || strippedLegacy, strippedLegacy
}

// ensureConnectionFinalizer adds our finalizer to the TemporalConnection so it
// cannot be deleted while this TWD still needs it for cleanup.
func (r *TemporalWorkerDeploymentReconciler) ensureConnectionFinalizer(
	ctx context.Context,
	l logr.Logger,
	tc *temporaliov1alpha1.TemporalConnection,
) error {
	changed, stripped := migrateFinalizer(tc, legacyTCFinalizer)
	if stripped {
		l.Info("stripped legacy fork finalizer from TemporalConnection", "connection", tc.Name, "finalizer", legacyTCFinalizer)
	}
	if changed {
		l.Info("updating finalizers on TemporalConnection", "connection", tc.Name)
		if err := r.Update(ctx, tc); err != nil {
			return fmt.Errorf("unable to update finalizers on TemporalConnection %q: %w", tc.Name, err)
		}
	}
	return nil
}

// removeConnectionFinalizerIfUnused removes our finalizer from the TemporalConnection
// if no other TWDs (besides the one being deleted) still reference it.
func (r *TemporalWorkerDeploymentReconciler) removeConnectionFinalizerIfUnused(
	ctx context.Context,
	l logr.Logger,
	deletingTWD *temporaliov1alpha1.TemporalWorkerDeployment,
) error {
	connectionName := deletingTWD.Spec.WorkerOptions.TemporalConnectionRef.Name

	// List all TWDs in the same namespace
	var twds temporaliov1alpha1.TemporalWorkerDeploymentList
	if err := r.List(ctx, &twds, client.InNamespace(deletingTWD.Namespace)); err != nil {
		return fmt.Errorf("unable to list TWDs: %w", err)
	}

	// Check if any other TWD (not the one being deleted) references this connection
	for i := range twds.Items {
		twd := &twds.Items[i]
		if twd.Name == deletingTWD.Name {
			continue
		}
		if twd.Spec.WorkerOptions.TemporalConnectionRef.Name == connectionName {
			l.Info("TemporalConnection still referenced by another TWD, keeping finalizer",
				"connection", connectionName, "referencedBy", twd.Name)
			return nil
		}
	}

	// No other TWDs reference this connection, remove the finalizer
	var tc temporaliov1alpha1.TemporalConnection
	if err := r.Get(ctx, types.NamespacedName{
		Name:      connectionName,
		Namespace: deletingTWD.Namespace,
	}, &tc); err != nil {
		if apierrors.IsNotFound(err) {
			return nil // already gone
		}
		return fmt.Errorf("unable to fetch TemporalConnection %q: %w", connectionName, err)
	}

	protectionRemoved := controllerutil.RemoveFinalizer(&tc, finalizerName)
	legacyRemoved := controllerutil.RemoveFinalizer(&tc, legacyTCFinalizer)
	if protectionRemoved || legacyRemoved {
		l.Info("Removing finalizers from TemporalConnection", "connection", connectionName)
		if err := r.Update(ctx, &tc); err != nil {
			return fmt.Errorf("unable to remove finalizer from TemporalConnection %q: %w", connectionName, err)
		}
	}

	return nil
}

// SetupWithManager sets up the controller with the Manager.
func (r *TemporalWorkerDeploymentReconciler) SetupWithManager(mgr ctrl.Manager) error {
	if err := mgr.GetFieldIndexer().IndexField(context.Background(), &appsv1.Deployment{}, deployOwnerKey, func(rawObj client.Object) []string {
		// grab the job object, extract the owner...
		deploy := rawObj.(*appsv1.Deployment)
		owner := metav1.GetControllerOf(deploy)

		if owner == nil {
			return nil
		}
		// ...make sure it's a TemporalWorker...
		// TODO(jlegrone): double check apiGVStr has the correct value
		if owner.APIVersion != apiGVStr || owner.Kind != "TemporalWorkerDeployment" {
			return nil
		}

		// ...and if so, return it
		return []string{owner.Name}
	}); err != nil {
		return err
	}

	// Index WorkerResourceTemplate by spec.temporalWorkerDeploymentRef.name for efficient listing.
	if err := mgr.GetFieldIndexer().IndexField(context.Background(), &temporaliov1alpha1.WorkerResourceTemplate{}, wrtWorkerRefKey, func(rawObj client.Object) []string {
		wrt, ok := rawObj.(*temporaliov1alpha1.WorkerResourceTemplate)
		if !ok {
			mgr.GetLogger().Error(errors.New("error indexing WorkerResourceTemplates"), "could not convert raw object", rawObj)
			return nil
		}
		return []string{wrt.Spec.TemporalWorkerDeploymentRef.Name}
	}); err != nil {
		return err
	}

	recoverPanic := !r.DisableRecoverPanic
	return ctrl.NewControllerManagedBy(mgr).
		For(&temporaliov1alpha1.TemporalWorkerDeployment{}).
		Owns(&appsv1.Deployment{}).
		Watches(&temporaliov1alpha1.TemporalConnection{}, handler.EnqueueRequestsFromMapFunc(r.findTWDsUsingConnection)).
		Watches(&temporaliov1alpha1.WorkerResourceTemplate{}, handler.EnqueueRequestsFromMapFunc(r.reconcileRequestForWRT)).
		WithOptions(controller.Options{
			// Bounded concurrency. At 100, a single TemporalConnection change
			// (which fans out to every TWD) or a restart could launch ~100
			// simultaneous reconciles, each issuing apiserver writes - enough
			// to trip HighApiServerRequestCount and starve leader-election lease
			// renewal. 4 keeps steady-state throughput ample for dozens of TWDs
			// at a 10s requeue while capping the burst.
			MaxConcurrentReconciles: 4,
			RecoverPanic:            &recoverPanic,
		}).
		Complete(r)
}

// reconcileRequestForWRT returns a reconcile.Request to reconcile the TWD associated with the
// supplied WRT.
func (r *TemporalWorkerDeploymentReconciler) reconcileRequestForWRT(ctx context.Context, wrt client.Object) []reconcile.Request {
	wrtObj, ok := wrt.(*temporaliov1alpha1.WorkerResourceTemplate)
	if !ok {
		return nil
	}
	return []reconcile.Request{
		{
			NamespacedName: types.NamespacedName{
				Name:      wrtObj.Spec.TemporalWorkerDeploymentRef.Name,
				Namespace: wrt.GetNamespace(),
			},
		},
	}
}

func (r *TemporalWorkerDeploymentReconciler) findTWDsUsingConnection(ctx context.Context, tc client.Object) []reconcile.Request {
	var requests []reconcile.Request

	// Find all TWDs in same namespace that reference this TC
	var twds temporaliov1alpha1.TemporalWorkerDeploymentList
	if err := r.List(ctx, &twds, client.InNamespace(tc.GetNamespace())); err != nil {
		return requests
	}

	// Filter to ones using this connection
	for _, twd := range twds.Items {
		if twd.Spec.WorkerOptions.TemporalConnectionRef.Name == tc.GetName() {
			// Enqueue a reconcile request for this TWD
			requests = append(requests, reconcile.Request{
				NamespacedName: types.NamespacedName{
					Name:      twd.Name,
					Namespace: twd.Namespace,
				},
			})
		}
	}

	return requests
}

func isAccessDeniedErr(err error) bool {
	var permDenied *serviceerror.PermissionDenied
	if errors.As(err, &permDenied) {
		return true
	}
	return grpcstatus.Code(err) == codes.Unauthenticated
}
