// Copyright 2026 The Agent Substrate Authors
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package functionaltest

import (
	"context"
	"fmt"
	"maps"
	"slices"
	"testing"

	"github.com/google/go-cmp/cmp"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"go.ate.dev/substrate/cmd/ate-setup/internal/kube"
)

// A write sends obj to the API server as one tool does. It sends a copy: the
// next write and DeleteApplied get obj as a manifest holds it.
type write func(ctx context.Context, obj *unstructured.Unstructured) error

// otherCreate creates obj as kubectl create does.
func otherCreate(ctx context.Context, obj *unstructured.Unstructured) error {
	if err := k8sClient.Create(ctx, obj.DeepCopy(), client.FieldOwner("kubectl-create")); err != nil {
		return fmt.Errorf("create by another tool: %w", err)
	}
	return nil
}

// otherApply applies obj as kubectl apply --server-side does.
func otherApply(ctx context.Context, obj *unstructured.Unstructured) error {
	data, err := obj.MarshalJSON()
	if err != nil {
		return fmt.Errorf("marshal: %w", err)
	}
	patch := client.RawPatch(types.ApplyPatchType, data)
	if err := k8sClient.Patch(ctx, obj.DeepCopy(), patch, client.FieldOwner("kubectl")); err != nil {
		return fmt.Errorf("apply by another tool: %w", err)
	}
	return nil
}

// setupApply applies obj as an install does.
func setupApply(ctx context.Context, obj *unstructured.Unstructured) error {
	return setupClient.Apply(ctx, []*unstructured.Unstructured{obj.DeepCopy()})
}

// setupPatch changes obj under the manager of ate-setup, without an apply.
func setupPatch(ctx context.Context, obj *unstructured.Unstructured) error {
	patch := client.RawPatch(types.MergePatchType, []byte(`{"data":{"patched":"true"}}`))
	if err := k8sClient.Patch(ctx, obj.DeepCopy(), patch, client.FieldOwner(kube.FieldManager)); err != nil {
		return fmt.Errorf("patch by ate-setup: %w", err)
	}
	return nil
}

// object is one object of a row, and the writes that put it into the cluster.
type object struct {
	*unstructured.Unstructured
	writes []write
}

func newObject(kind, name string, writes []write) object {
	obj := &unstructured.Unstructured{}
	obj.SetAPIVersion("v1")
	obj.SetKind(kind)
	obj.SetName(name)
	return object{Unstructured: obj, writes: writes}
}

func configMap(name string, writes ...write) object {
	obj := newObject("ConfigMap", name, writes)
	obj.Object["data"] = map[string]any{"key": "value"}
	return obj
}

// serviceAccount returns a ServiceAccount with only a name. The API server
// records no managedFields for it, whichever tool writes it.
func serviceAccount(name string, writes ...write) object {
	return newObject("ServiceAccount", name, writes)
}

func key(obj *unstructured.Unstructured) string {
	return obj.GetKind() + "/" + obj.GetName()
}

// TestDeleteApplied runs DeleteApplied on what the API server stores for the
// writes of ate-setup and of another tool.
func TestDeleteApplied(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name string
		objs []object
		// want lists the objects that exist after DeleteApplied.
		want []string
	}{
		{name: "applied", objs: []object{configMap("a", setupApply)}},
		{
			name: "applied, after a create by another tool",
			objs: []object{configMap("a", otherCreate, setupApply)},
		},
		{
			name: "applied by another tool",
			objs: []object{configMap("a", otherApply)},
			want: []string{"ConfigMap/a"},
		},
		{
			name: "only patched by this tool",
			objs: []object{configMap("a", otherCreate, setupPatch)},
			want: []string{"ConfigMap/a"},
		},
		{
			name: "kept and applied",
			objs: []object{configMap("a", otherCreate), configMap("b", setupApply)},
			want: []string{"ConfigMap/a"},
		},
		{
			name: "no manager, with an applied object",
			objs: []object{serviceAccount("a", otherCreate), configMap("a", setupApply)},
		},
		{
			name: "no manager, with an object of another tool",
			objs: []object{serviceAccount("a", setupApply), configMap("a", otherCreate)},
			want: []string{"ConfigMap/a", "ServiceAccount/a"},
		},
		{
			name: "no manager, alone",
			objs: []object{serviceAccount("a", setupApply)},
			want: []string{"ServiceAccount/a"},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			ctx := t.Context()
			ns := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{GenerateName: "delete-applied-"}}
			if err := k8sClient.Create(ctx, ns); err != nil {
				t.Fatalf("create namespace: %v", err)
			}
			t.Cleanup(func() {
				if err := k8sClient.Delete(context.Background(), ns); err != nil {
					t.Errorf("delete namespace: %v", err)
				}
			})

			var objs []*unstructured.Unstructured
			for _, o := range tc.objs {
				obj := o.DeepCopy()
				obj.SetNamespace(ns.Name)
				for _, write := range o.writes {
					if err := write(ctx, obj); err != nil {
						t.Fatalf("write %s: %v", key(obj), err)
					}
				}
				objs = append(objs, obj)
			}

			// live returns the objects that exist, by key.
			live := func() map[string]*unstructured.Unstructured {
				t.Helper()
				found := map[string]*unstructured.Unstructured{}
				for _, obj := range objs {
					got := obj.DeepCopy()
					err := k8sClient.Get(ctx, client.ObjectKeyFromObject(obj), got)
					if apierrors.IsNotFound(err) {
						continue
					}
					if err != nil {
						t.Fatalf("get %s: %v", key(obj), err)
					}
					found[key(obj)] = got
				}
				return found
			}

			if err := setupClient.DeleteApplied(ctx, objs); err != nil {
				t.Fatalf("DeleteApplied() error = %v", err)
			}
			kept := live()
			if diff := cmp.Diff(tc.want, slices.Sorted(maps.Keys(kept))); diff != "" {
				t.Errorf("objects after DeleteApplied() (-want +got):\n%s", diff)
			}

			if err := setupClient.DeleteApplied(ctx, objs); err != nil {
				t.Fatalf("second DeleteApplied() error = %v", err)
			}
			if diff := cmp.Diff(kept, live()); diff != "" {
				t.Errorf("objects after the second DeleteApplied() (-want +got):\n%s", diff)
			}
		})
	}
}
