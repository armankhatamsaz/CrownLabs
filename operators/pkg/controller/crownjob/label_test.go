// Copyright 2020-2026 Politecnico di Torino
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

package crownjob_test

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	kerrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	clv1alpha2 "github.com/netgroup-polito/CrownLabs/operators/api/v1alpha2"
	"github.com/netgroup-polito/CrownLabs/operators/pkg/controller/crownjob"
)

var _ = Describe("The label of the Workspace on the CrownJobs", func() {
	const label = "crownlabs.polito.it/workspace"
	sh := []string{"sh", "-c", "true"}

	// labeledCrownJob creates a CrownJob with the given labels, as its tenant can do.
	labeledCrownJob := func(instanceName string, labels map[string]string) *clv1alpha2.CrownJob {
		crownJobCounter++
		cj := &clv1alpha2.CrownJob{
			ObjectMeta: metav1.ObjectMeta{Name: fmt.Sprintf("cj-%d", crownJobCounter), Namespace: tenantNamespace, Labels: labels},
			Spec:       clv1alpha2.CrownJobSpec{Instance: instanceName, Args: sh},
		}
		ExpectWithOffset(1, k8sClient.Create(ctx, cj)).To(Succeed())
		return cj
	}
	labelsOf := func(cj *clv1alpha2.CrownJob) map[string]string {
		var current clv1alpha2.CrownJob
		ExpectWithOffset(1, k8sClient.Get(ctx, client.ObjectKeyFromObject(cj), &current)).To(Succeed())
		labels := map[string]string{}
		maps.Copy(labels, current.Labels)
		return labels
	}

	DescribeTable("Following the Template of the Instance",
		func(instanceName string, labels, expected map[string]string, reason string) {
			cj := labeledCrownJob(instanceName, labels)
			reconcileCrownJob(cj)
			Expect(labelsOf(cj)).To(Equal(expected))
			Expect(crownJobStatus(cj).Reason).To(Equal(reason))
		},
		Entry("a job that enters the queue", "inst",
			nil, map[string]string{label: workspaceName}, crownjob.ReasonInQueue),
		Entry("a job that is refused", "inst-nojob",
			nil, map[string]string{label: workspaceName}, crownjob.ReasonCannotStart),
		Entry("a job that its tenant labeled with another workspace, and with a label of its own", "inst",
			map[string]string{label: prioWorkspace, "user/key": "value"}, map[string]string{label: workspaceName, "user/key": "value"}, crownjob.ReasonInQueue),
		Entry("a job of a missing instance, labeled by its tenant", "ghost",
			map[string]string{label: workspaceName, "user/key": "value"}, map[string]string{"user/key": "value"}, crownjob.ReasonCannotStart),
		Entry("a job of an instance whose template is missing, labeled by its tenant", "inst-ghosttpl",
			map[string]string{label: workspaceName}, map[string]string{}, crownjob.ReasonCannotStart),
		Entry("a job of a template that belongs to no workspace, labeled by its tenant", "inst-nows",
			map[string]string{label: workspaceName}, map[string]string{}, crownjob.ReasonCannotStart),
	)

	It("Should not follow the label of the Instance, which its tenant can change", func() {
		createInstance(tenantNamespace, "inst-label", "tpl", tenantName, true)
		inst, err := getInstance("inst-label")
		Expect(err).ToNot(HaveOccurred())
		inst.Labels = map[string]string{label: prioWorkspace}
		Expect(k8sClient.Update(ctx, inst)).To(Succeed())

		cj := newCrownJob("inst-label", sh, "")
		reconcileCrownJob(cj)
		Expect(labelsOf(cj)).To(HaveKeyWithValue(label, workspaceName))
	})

	It("Should read the Instance no more once the Job exists", func() {
		cj := newCrownJob("inst", sh, "")
		reads := 0
		reconciler := crownJobReconciler
		reconciler.APIReader = interceptor.NewClient(fakeWatchClient{k8sClient}, interceptor.Funcs{
			Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
				if _, ok := obj.(*clv1alpha2.Instance); ok {
					reads++
				}
				return c.Get(ctx, key, obj, opts...)
			},
		})
		request := ctrl.Request{NamespacedName: client.ObjectKeyFromObject(cj)}
		_, err := reconciler.Reconcile(ctx, request)
		Expect(err).ToNot(HaveOccurred())
		Expect(crownJobStatus(cj).RunFolder).ToNot(BeEmpty())
		Expect(reads).To(BeNumerically(">", 0))

		reads = 0
		_, err = reconciler.Reconcile(ctx, request)
		Expect(err).ToNot(HaveOccurred())
		Expect(reads).To(BeZero())
	})

	It("Should add it to a job in the queue that has none, e.g. created before the operator set it", func() {
		cj := newCrownJob("inst", sh, "")
		reconcileCrownJob(cj)
		Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(cj), cj)).To(Succeed())
		cj.Labels = nil
		Expect(k8sClient.Update(ctx, cj)).To(Succeed())

		reconcileCrownJob(cj)
		Expect(labelsOf(cj)).To(HaveKeyWithValue(label, workspaceName))
		Expect(crownJobStatus(cj).Reason).To(Equal(crownjob.ReasonInQueue))
	})

	DescribeTable("Keeping it on a job that waits, when the Workspace can be read no more",
		func(name string, gone func(name string) client.Object) {
			createTemplate("tpl-"+name, workspaceName, &clv1alpha2.TemplateJob{EnvironmentName: envName, Editable: true}, 1, 50)
			createInstance(tenantNamespace, "inst-"+name, "tpl-"+name, tenantName, false)
			cj := newCrownJob("inst-"+name, sh, "")
			reconcileCrownJob(cj)
			Expect(crownJobStatus(cj).Reason).To(Equal(crownjob.ReasonInstanceNotReady))
			Expect(labelsOf(cj)).To(HaveKeyWithValue(label, workspaceName))

			Expect(k8sClient.Delete(ctx, gone(name))).To(Succeed())
			reconcileCrownJob(cj)
			Expect(crownJobStatus(cj).Reason).To(Equal(crownjob.ReasonCannotStart))
			Expect(labelsOf(cj)).To(HaveKeyWithValue(label, workspaceName))
		},
		Entry("the Instance is deleted", "label-noinst", func(name string) client.Object {
			return &clv1alpha2.Instance{ObjectMeta: metav1.ObjectMeta{Name: "inst-" + name, Namespace: tenantNamespace}}
		}),
		Entry("the Template is deleted", "label-notpl", func(name string) client.Object {
			return &clv1alpha2.Template{ObjectMeta: metav1.ObjectMeta{Name: "tpl-" + name, Namespace: workspaceNamespace}}
		}),
	)

	It("Should fail, and change nothing, when the Instance cannot be read", func() {
		cj := labeledCrownJob("inst", map[string]string{label: prioWorkspace})
		reconciler := crownJobReconciler
		reconciler.APIReader = interceptor.NewClient(fakeWatchClient{k8sClient}, interceptor.Funcs{
			Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
				if _, ok := obj.(*clv1alpha2.Instance); ok {
					return errors.New("no answer")
				}
				return c.Get(ctx, key, obj, opts...)
			},
		})
		_, err := reconciler.Reconcile(ctx, ctrl.Request{NamespacedName: client.ObjectKeyFromObject(cj)})
		Expect(err).To(MatchError(ContainSubstring("no answer")))
		Expect(labelsOf(cj)).To(Equal(map[string]string{label: prioWorkspace}))
		Expect(crownJobStatus(cj).Phase).To(BeEmpty())
	})

	It("Should try again, before any other step, when the CrownJob changes while it is labeled", func() {
		cj := newCrownJob("inst", sh, "")
		reconciler := crownJobReconciler
		reconciler.Client = interceptor.NewClient(fakeWatchClient{k8sClient}, interceptor.Funcs{
			Patch: func(ctx context.Context, c client.WithWatch, obj client.Object, patch client.Patch, opts ...client.PatchOption) error {
				if _, ok := obj.(*clv1alpha2.CrownJob); ok {
					var current clv1alpha2.CrownJob
					Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(obj), &current)).To(Succeed())
					current.Annotations = map[string]string{"changed": "meanwhile"}
					Expect(k8sClient.Update(ctx, &current)).To(Succeed())
				}
				return c.Patch(ctx, obj, patch, opts...)
			},
		})
		result, err := reconciler.Reconcile(ctx, ctrl.Request{NamespacedName: client.ObjectKeyFromObject(cj)})
		Expect(err).ToNot(HaveOccurred())
		Expect(result).To(Equal(ctrl.Result{RequeueAfter: time.Second}))
		Expect(labelsOf(cj)).To(BeEmpty())
		Expect(crownJobStatus(cj).Phase).To(BeEmpty())
		_, err = getJob(cj.Name)
		Expect(kerrors.IsNotFound(err)).To(BeTrue())

		reconcileCrownJob(cj)
		Expect(labelsOf(cj)).To(HaveKeyWithValue(label, workspaceName))
		Expect(crownJobStatus(cj).Reason).To(Equal(crownjob.ReasonInQueue))
	})
})
