// Copyright 2026 Google LLC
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

package apivalidation

import (
	"fmt"
	"maps"
	"regexp"
	"slices"
	"strings"

	"github.com/google/ax/pkg/apis/v1alpha1"
	"k8s.io/apimachinery/pkg/util/validation/field"
)

// Substrate matches a worker selector against WorkerPool labels and accepts at
// most maxWorkerLabels of them, each a valid Kubernetes label.
const maxWorkerLabels = 10

var (
	labelNameRegexp  = regexp.MustCompile(`^[A-Za-z0-9]([-A-Za-z0-9_.]*[A-Za-z0-9])?$`)
	labelValueRegexp = regexp.MustCompile(`^([A-Za-z0-9]([-A-Za-z0-9_.]*[A-Za-z0-9])?)?$`)
	dnsSubdomain     = regexp.MustCompile(`^[a-z0-9]([-a-z0-9]*[a-z0-9])?(\.[a-z0-9]([-a-z0-9]*[a-z0-9])?)*$`)
)

// validateProfileWorkerLabels reports the problems with a profile's
// worker_labels: they need image, they exclude ate_template, and they must be
// at most maxWorkerLabels valid Kubernetes labels.
func validateProfileWorkerLabels(fldPath *field.Path, p *v1alpha1.Profile) field.ErrorList {
	labels := p.GetWorkerLabels()
	if len(labels) == 0 {
		return nil
	}
	labelsPath := fldPath.Child("worker_labels")
	var errs field.ErrorList
	switch {
	case p.GetAteTemplate() != nil:
		errs = append(errs, field.Forbidden(labelsPath, "cannot be combined with ate_template"))
	case p.GetImage() == "":
		errs = append(errs, field.Required(fldPath.Child("image"), "must be set when worker_labels is set"))
	}
	return append(errs, validateWorkerLabels(labelsPath, labels)...)
}

func validateWorkerLabels(fldPath *field.Path, labels map[string]string) field.ErrorList {
	var errs field.ErrorList
	if len(labels) > maxWorkerLabels {
		errs = append(errs, field.TooMany(fldPath, len(labels), maxWorkerLabels))
	}
	for _, k := range slices.Sorted(maps.Keys(labels)) {
		if !validLabelKey(k) {
			errs = append(errs, field.Invalid(fldPath.Child(k), field.OmitValueType{}, fmt.Sprintf("invalid label key %q: must be a Kubernetes label key", k)))
		}
		if v := labels[k]; len(v) > 63 || !labelValueRegexp.MatchString(v) {
			errs = append(errs, field.Invalid(fldPath.Child(k), v, "must be a Kubernetes label value"))
		}
	}
	return errs
}

// ParseWorkerLabels parses a comma-separated key=value list, such as
// "workload=ax,zone=a", into worker labels and validates them like
// spec.profile.worker_labels. An empty string yields nil.
func ParseWorkerLabels(s string) (map[string]string, error) {
	if strings.TrimSpace(s) == "" {
		return nil, nil
	}
	labels := map[string]string{}
	for _, pair := range strings.Split(s, ",") {
		k, v, ok := strings.Cut(strings.TrimSpace(pair), "=")
		if !ok {
			return nil, fmt.Errorf("invalid worker label %q: want key=value", pair)
		}
		if _, dup := labels[k]; dup {
			return nil, fmt.Errorf("duplicate worker label key %q", k)
		}
		labels[k] = v
	}
	if errs := validateWorkerLabels(field.NewPath("worker labels"), labels); len(errs) > 0 {
		return nil, errs.ToAggregate()
	}
	return labels, nil
}

// validLabelKey reports whether k is a Kubernetes label key: a name of at most
// 63 characters, optionally preceded by a DNS subdomain prefix of at most 253
// characters and a slash.
func validLabelKey(k string) bool {
	prefix, name, hasPrefix := strings.Cut(k, "/")
	if !hasPrefix {
		prefix, name = "", k
	}
	if len(name) > 63 || !labelNameRegexp.MatchString(name) {
		return false
	}
	return !hasPrefix || (len(prefix) <= 253 && dnsSubdomain.MatchString(prefix))
}
