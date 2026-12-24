package actionsgithubcom

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/actions/actions-runner-controller/apis/actions.github.com/v1alpha1"
	"github.com/go-logr/logr"
	"github.com/stretchr/testify/require"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/rest"
	toolscache "k8s.io/client-go/tools/cache"
	framework "k8s.io/client-go/tools/cache/testing"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

// Use the real indexed cache with in-memory watch sources. The fake client
// serializes objects and does not model the cache's copy behavior.
func BenchmarkRunnerSetSteadyState(b *testing.B) {
	for _, n := range []int{1, 100, 1000} {
		b.Run(fmt.Sprintf("runners=%d", n), func(b *testing.B) {
			sets, runners := framework.NewFakeControllerSource(), framework.NewFakeControllerSource()
			b.Cleanup(sets.Shutdown)
			b.Cleanup(runners.Shutdown)
			set := benchmarkEphemeralRunnerSet()
			set.Name, set.Namespace = "set", "default"
			set.Finalizers = []string{EphemeralRunnerSetFinalizerName}
			set.Spec.Replicas = n
			set.Status.Phase = v1alpha1.EphemeralRunnerSetPhaseRunning
			sets.Add(set)
			gv := v1alpha1.GroupVersion
			for i := range n {
				runner := &v1alpha1.EphemeralRunner{Spec: *set.Spec.EphemeralRunnerSpec.DeepCopy()}
				runner.Name, runner.Namespace = fmt.Sprintf("runner-%d", i), set.Namespace
				runner.OwnerReferences = []metav1.OwnerReference{*metav1.NewControllerRef(set, gv.WithKind("EphemeralRunnerSet"))}
				runner.Annotations = map[string]string{AnnotationKeyPatchID: fmt.Sprint(set.Spec.PatchID)}
				runner.Status.Phase = v1alpha1.EphemeralRunnerPhaseRunning
				runners.Add(runner)
			}

			scheme := benchmarkScheme(b)
			mapper := meta.NewDefaultRESTMapper([]schema.GroupVersion{gv})
			mapper.Add(gv.WithKind("EphemeralRunner"), meta.RESTScopeNamespace)
			mapper.Add(gv.WithKind("EphemeralRunnerSet"), meta.RESTScopeNamespace)
			cfg := &rest.Config{Host: "https://localhost"}
			c, err := cache.New(cfg, cache.Options{
				Scheme: scheme, Mapper: mapper,
				NewInformer: func(_ toolscache.ListerWatcher, obj runtime.Object, period time.Duration, indexes toolscache.Indexers) toolscache.SharedIndexInformer {
					source := runners
					if _, ok := obj.(*v1alpha1.EphemeralRunnerSet); ok {
						source = sets
					}
					return toolscache.NewSharedIndexInformer(source, obj, period, indexes)
				},
			})
			require.NoError(b, err)
			ctx := b.Context()
			require.NoError(b, c.IndexField(ctx, &v1alpha1.EphemeralRunner{}, resourceOwnerKey, newGroupVersionOwnerKindIndexer("EphemeralRunnerSet")))
			_, err = c.GetInformer(ctx, set)
			require.NoError(b, err)
			done := make(chan error, 1)
			go func() { done <- c.Start(ctx) }()
			b.Cleanup(func() { require.NoError(b, <-done) })
			syncCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
			defer cancel()
			require.True(b, c.WaitForCacheSync(syncCtx))
			cl, err := client.New(cfg, client.Options{Scheme: scheme, Mapper: mapper, Cache: &client.CacheOptions{Reader: c}})
			require.NoError(b, err)
			req := ctrl.Request{NamespacedName: client.ObjectKeyFromObject(set)}
			require.NoError(b, cl.Get(ctx, req.NamespacedName, &v1alpha1.EphemeralRunnerSet{}))
			var list v1alpha1.EphemeralRunnerList
			require.NoError(b, cl.List(ctx, &list, client.InNamespace(set.Namespace), client.MatchingFields{resourceOwnerKey: set.Name}))
			require.Len(b, list.Items, n)
			r := &EphemeralRunnerSetReconciler{Client: cl, Scheme: scheme, Log: logr.Discard()}
			b.ReportAllocs()
			for b.Loop() {
				result, err := r.Reconcile(ctx, req)
				if err != nil || !result.IsZero() {
					b.Fatalf("unexpected reconcile result: %v, %v", result, err)
				}
			}
		})
	}
}
