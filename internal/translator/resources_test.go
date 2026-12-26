package translator

import (
	"testing"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
)

func TestRequestedCPU(t *testing.T) {
	tests := []struct {
		name    string
		request string
		limit   string
		want    int
		wantErr bool
	}{
		{"valid_2cpu", "2", "2", 2, false},
		{"valid_4cpu", "4", "4", 4, false},
		{"valid_8cpu", "8", "8", 8, false},
		{"limit_exceeds_request", "2", "8", 0, true},
		{"missing_limit", "2", "", 0, true},
		{"missing_request", "", "2", 0, true},
		{"fractional_cpu", "500m", "500m", 1, false},
		{"fractional_1500m", "1500m", "1500m", 2, false},
		{"fractional_2100m", "2100m", "2100m", 3, false},
		{"zero_cpu", "0", "0", 0, true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			requests := corev1.ResourceList{}
			limits := corev1.ResourceList{}

			if tt.request != "" {
				requests[corev1.ResourceCPU] =
					resource.MustParse(tt.request)
			}

			if tt.limit != "" {
				limits[corev1.ResourceCPU] =
					resource.MustParse(tt.limit)
			}

			pod := &corev1.Pod{
				Spec: corev1.PodSpec{
					Containers: []corev1.Container{
						{
							Name: "compute",
							Resources: corev1.ResourceRequirements{
								Requests: requests,
								Limits:   limits,
							},
						},
					},
				},
			}

			got, err := RequestedCPU(pod)

			if (err != nil) != tt.wantErr {
				t.Fatalf("CPU=%d error=%v wantErr=%v",
					got, err, tt.wantErr)
			}

			if got != tt.want {
				t.Errorf("got %d, want %d", got, tt.want)
			}
		})
	}
}
