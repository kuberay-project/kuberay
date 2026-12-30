package utils

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	networkingv1 "k8s.io/api/networking/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	rayv1 "github.com/ray-project/kuberay/ray-operator/apis/ray/v1"
)

func TestValidateIngressConfig(t *testing.T) {
	testcases := []struct {
		name               string
		allowedAnnotations []string
		allowedClasses     []string
		hostPattern        string
		expectErr          bool
	}{
		{name: "all empty defaults"},
		{name: "all wildcards", allowedAnnotations: []string{"*"}, allowedClasses: []string{"*"}, hostPattern: "*"},
		{
			name:               "valid exact entries and wildcard namespace host pattern",
			allowedAnnotations: []string{"nginx.ingress.kubernetes.io/ssl-redirect", "example.com/key_1", IngressClassAnnotationKey},
			allowedClasses:     []string{"nginx", "internal.ingress.example"},
			hostPattern:        "*.{namespace}.example.com",
		},
		{name: "valid exact host with placeholders", hostPattern: "{name}.{namespace}.example.com"},
		{name: "valid exact static host", hostPattern: "ray.example.com"},
		{name: "valid wildcard with both placeholders", hostPattern: "*.{name}.{namespace}.example.com"},

		// Invalid annotations
		{name: "annotation prefix wildcard rejected", allowedAnnotations: []string{"prefix/*"}, expectErr: true},
		{name: "annotation wildcard in suffix rejected", allowedAnnotations: []string{"example.com/foo-*"}, expectErr: true},
		{name: "annotation empty rejected", allowedAnnotations: []string{""}, expectErr: true},
		{name: "annotation whitespace rejected", allowedAnnotations: []string{" "}, expectErr: true},
		{name: "annotation padded wildcard rejected", allowedAnnotations: []string{" * "}, expectErr: true},
		{name: "annotation padded key rejected", allowedAnnotations: []string{"example.com/key "}, expectErr: true},
		{name: "annotation multiple slashes rejected", allowedAnnotations: []string{"a/b/c"}, expectErr: true},

		// Invalid classes
		{name: "class empty rejected", allowedClasses: []string{""}, expectErr: true},
		{name: "class whitespace rejected", allowedClasses: []string{" nginx "}, expectErr: true},
		{name: "class uppercase rejected", allowedClasses: []string{"Nginx"}, expectErr: true},
		{name: "class partial wildcard rejected", allowedClasses: []string{"nginx-*"}, expectErr: true},
		{name: "class trailing dot rejected", allowedClasses: []string{"nginx."}, expectErr: true},
		{name: "class slash rejected", allowedClasses: []string{"ns/nginx"}, expectErr: true},

		// Invalid host patterns
		{name: "host pattern whitespace rejected", hostPattern: "ray.example.com ", expectErr: true},
		{name: "host pattern internal space rejected", hostPattern: "ray example.com", expectErr: true},
		{name: "host pattern newline rejected", hostPattern: "ray.example.com\n", expectErr: true},
		{name: "host pattern control char rejected", hostPattern: "ray.\x00example.com", expectErr: true},
		{name: "host pattern del char rejected", hostPattern: "ray.\x7fexample.com", expectErr: true},
		{name: "host pattern uppercase rejected", hostPattern: "Ray.example.com", expectErr: true},
		{name: "host pattern uppercase placeholder rejected", hostPattern: "{NAMESPACE}.example.com", expectErr: true},
		{name: "host pattern unknown placeholder rejected", hostPattern: "{cluster}.example.com", expectErr: true},
		{name: "host pattern double brace rejected", hostPattern: "{{namespace}}.example.com", expectErr: true},
		{name: "host pattern unclosed brace rejected", hostPattern: "{namespace.example.com", expectErr: true},
		{name: "host pattern double wildcard rejected", hostPattern: "*.*.example.com", expectErr: true},
		{name: "host pattern mid wildcard rejected", hostPattern: "foo.*.example.com", expectErr: true},
		{name: "host pattern inline wildcard rejected", hostPattern: "*foo.example.com", expectErr: true},
		{name: "host pattern bare wildcard dot rejected", hostPattern: "*.", expectErr: true},
		{name: "host pattern trailing dot rejected", hostPattern: "*.{namespace}.example.com.", expectErr: true},
		{name: "host pattern empty label rejected", hostPattern: "foo..example.com", expectErr: true},
		{name: "host pattern leading dot rejected", hostPattern: ".example.com", expectErr: true},
	}

	for _, tc := range testcases {
		t.Run(tc.name, func(t *testing.T) {
			err := ValidateIngressConfig(tc.allowedAnnotations, tc.allowedClasses, tc.hostPattern)
			if tc.expectErr {
				require.Error(t, err)
			} else {
				require.NoError(t, err)
			}
		})
	}
}

func TestFilterIngressAnnotations(t *testing.T) {
	input := map[string]string{
		IngressClassAnnotationKey:                          "nginx",
		"nginx.ingress.kubernetes.io/ssl-redirect":         "true",
		"kubectl.kubernetes.io/last-applied-configuration": "{}",
		"ray.io/kuberay-version":                           "nightly",
	}

	assert.Nil(t, FilterIngressAnnotations(nil, []string{"*"}, true))
	assert.Nil(t, FilterIngressAnnotations(map[string]string{}, []string{"*"}, true))
	assert.Nil(t, FilterIngressAnnotations(input, nil, true))
	assert.Nil(t, FilterIngressAnnotations(input, []string{}, true))
	assert.Nil(t, FilterIngressAnnotations(input, []string{"example.com/nonexistent"}, true))
	assert.Nil(t, FilterIngressAnnotations(input, []string{IngressClassAnnotationKey}, true))
	assert.Nil(t, FilterIngressAnnotations(map[string]string{IngressClassAnnotationKey: "nginx"}, []string{"*"}, true))

	assert.Equal(t, map[string]string{
		"nginx.ingress.kubernetes.io/ssl-redirect": "true",
	}, FilterIngressAnnotations(input, []string{IngressClassAnnotationKey, "nginx.ingress.kubernetes.io/ssl-redirect"}, true))

	assert.Equal(t, map[string]string{
		"nginx.ingress.kubernetes.io/ssl-redirect":         "true",
		"kubectl.kubernetes.io/last-applied-configuration": "{}",
		"ray.io/kuberay-version":                           "nightly",
	}, FilterIngressAnnotations(input, []string{"*"}, true))

	assert.Equal(t, map[string]string{
		IngressClassAnnotationKey: "nginx",
	}, FilterIngressAnnotations(input, []string{IngressClassAnnotationKey}, false))

	assert.Equal(t, input, FilterIngressAnnotations(input, []string{"*"}, false))
}

func TestValidateIngressForPolicy(t *testing.T) {
	newCluster := func(annotations map[string]string, opts *rayv1.IngressOptions) *rayv1.RayCluster {
		return &rayv1.RayCluster{
			ObjectMeta: metav1.ObjectMeta{
				Name:        "my-cluster",
				Namespace:   "team-a",
				Annotations: annotations,
			},
			Spec: rayv1.RayClusterSpec{
				HeadGroupSpec: rayv1.HeadGroupSpec{
					IngressOptions: opts,
				},
			},
		}
	}

	nginxAnn := map[string]string{IngressClassAnnotationKey: "nginx"}
	validOpts := &rayv1.IngressOptions{Host: new("app.team-a.example.com")}

	testcases := []struct {
		name           string
		cluster        *rayv1.RayCluster
		allowedClasses []string
		hostPattern    string
		errContains    string
	}{
		// Class checks
		{
			name:        "empty allowedClasses rejects set class",
			cluster:     newCluster(nginxAnn, validOpts),
			hostPattern: "*",
			errContains: "--allowed-ingress-classes",
		},
		{
			name:        "empty allowedClasses rejects omitted class",
			cluster:     newCluster(nil, validOpts),
			hostPattern: "*",
			errContains: "--allowed-ingress-classes",
		},
		{
			name:           "empty class annotation rejected even with wildcard class",
			cluster:        newCluster(map[string]string{IngressClassAnnotationKey: ""}, validOpts),
			allowedClasses: []string{"*"},
			hostPattern:    "*",
			errContains:    "must not be empty",
		},
		{
			name:           "omitted class allowed with wildcard class",
			cluster:        newCluster(nil, validOpts),
			allowedClasses: []string{"*"},
			hostPattern:    "*",
		},
		{
			name:           "omitted class rejected with explicit class list",
			cluster:        newCluster(nil, validOpts),
			allowedClasses: []string{"nginx"},
			hostPattern:    "*",
			errContains:    "required",
		},
		{
			name:           "disallowed class rejected",
			cluster:        newCluster(map[string]string{IngressClassAnnotationKey: "other"}, validOpts),
			allowedClasses: []string{"nginx"},
			hostPattern:    "*",
			errContains:    "not in allowedIngressClasses",
		},
		{
			name:           "allowed exact class accepted",
			cluster:        newCluster(nginxAnn, validOpts),
			allowedClasses: []string{"internal", "nginx"},
			hostPattern:    "*",
		},

		// Path checks (run even when hostPattern is "*")
		{
			name:           "empty path rejected",
			cluster:        newCluster(nginxAnn, &rayv1.IngressOptions{Path: new("")}),
			allowedClasses: []string{"*"},
			hostPattern:    "*",
			errContains:    "must not be empty",
		},
		{
			name:           "path without leading slash rejected",
			cluster:        newCluster(nginxAnn, &rayv1.IngressOptions{Path: new("dashboard")}),
			allowedClasses: []string{"*"},
			hostPattern:    "*",
			errContains:    "must start with '/'",
		},
		{
			name:           "path with space rejected",
			cluster:        newCluster(nginxAnn, &rayv1.IngressOptions{Path: new("/dash board")}),
			allowedClasses: []string{"*"},
			hostPattern:    "*",
			errContains:    "whitespace or control",
		},
		{
			name:           "path with newline rejected",
			cluster:        newCluster(nginxAnn, &rayv1.IngressOptions{Path: new("/dash\nboard")}),
			allowedClasses: []string{"*"},
			hostPattern:    "*",
			errContains:    "whitespace or control",
		},
		{
			name:           "path with control char rejected",
			cluster:        newCluster(nginxAnn, &rayv1.IngressOptions{Path: new("/dash\x1fboard")}),
			allowedClasses: []string{"*"},
			hostPattern:    "*",
			errContains:    "whitespace or control",
		},
		{
			name:           "path with del char rejected",
			cluster:        newCluster(nginxAnn, &rayv1.IngressOptions{Path: new("/dash\x7fboard")}),
			allowedClasses: []string{"*"},
			hostPattern:    "*",
			errContains:    "whitespace or control",
		},
		{
			name:           "valid path accepted",
			cluster:        newCluster(nginxAnn, &rayv1.IngressOptions{Path: new("/dashboard/(.*)")}),
			allowedClasses: []string{"*"},
			hostPattern:    "*",
		},

		// Host pattern empty
		{
			name:           "empty hostPattern rejects set host",
			cluster:        newCluster(nginxAnn, validOpts),
			allowedClasses: []string{"nginx"},
			errContains:    "--allowed-ingress-host-pattern",
		},
		{
			name:           "empty hostPattern rejects omitted host",
			cluster:        newCluster(nginxAnn, nil),
			allowedClasses: []string{"nginx"},
			errContains:    "--allowed-ingress-host-pattern",
		},

		// Host pattern wildcard "*"
		{
			name:           "wildcard hostPattern allows omitted host",
			cluster:        newCluster(nginxAnn, nil),
			allowedClasses: []string{"nginx"},
			hostPattern:    "*",
		},
		{
			name:           "wildcard hostPattern allows host and tls hosts",
			cluster:        newCluster(nginxAnn, &rayv1.IngressOptions{Host: new("any.example.com"), TLS: []networkingv1.IngressTLS{{Hosts: []string{"any.example.com"}, SecretName: "tls"}}}),
			allowedClasses: []string{"nginx"},
			hostPattern:    "*",
		},
		{
			name:           "wildcard hostPattern rejects whitespace in host",
			cluster:        newCluster(nginxAnn, &rayv1.IngressOptions{Host: new("any.example.com ")}),
			allowedClasses: []string{"nginx"},
			hostPattern:    "*",
			errContains:    "whitespace or control",
		},
		{
			name:           "wildcard hostPattern rejects control char in host",
			cluster:        newCluster(nginxAnn, &rayv1.IngressOptions{Host: new("any\r.example.com")}),
			allowedClasses: []string{"nginx"},
			hostPattern:    "*",
			errContains:    "whitespace or control",
		},
		{
			name:           "wildcard hostPattern rejects empty tls host",
			cluster:        newCluster(nginxAnn, &rayv1.IngressOptions{Host: new("any.example.com"), TLS: []networkingv1.IngressTLS{{Hosts: []string{""}}}}),
			allowedClasses: []string{"nginx"},
			hostPattern:    "*",
			errContains:    "tls[0].hosts[0] must not be empty",
		},
		{
			name:           "wildcard hostPattern rejects whitespace in tls host",
			cluster:        newCluster(nginxAnn, &rayv1.IngressOptions{Host: new("any.example.com"), TLS: []networkingv1.IngressTLS{{Hosts: []string{"ok.example.com", "bad\thost"}}}}),
			allowedClasses: []string{"nginx"},
			hostPattern:    "*",
			errContains:    "tls[0].hosts[1]",
		},

		// Concrete host patterns
		{
			name:           "concrete pattern rejects omitted ingressOptions",
			cluster:        newCluster(nginxAnn, nil),
			allowedClasses: []string{"nginx"},
			hostPattern:    "*.{namespace}.example.com",
			errContains:    "ingressOptions.host is required",
		},
		{
			name:           "concrete pattern rejects empty host",
			cluster:        newCluster(nginxAnn, &rayv1.IngressOptions{Host: new("")}),
			allowedClasses: []string{"nginx"},
			hostPattern:    "*.{namespace}.example.com",
			errContains:    "ingressOptions.host is required",
		},
		{
			name:           "wildcard namespace pattern accepts matching subdomain",
			cluster:        newCluster(nginxAnn, &rayv1.IngressOptions{Host: new("app.team-a.example.com")}),
			allowedClasses: []string{"nginx"},
			hostPattern:    "*.{namespace}.example.com",
		},
		{
			name:           "wildcard namespace pattern rejects bare suffix without dot",
			cluster:        newCluster(nginxAnn, &rayv1.IngressOptions{Host: new("team-a.example.com")}),
			allowedClasses: []string{"nginx"},
			hostPattern:    "*.{namespace}.example.com",
			errContains:    "does not match",
		},
		{
			name:           "wildcard namespace pattern enforces dot boundary",
			cluster:        newCluster(nginxAnn, &rayv1.IngressOptions{Host: new("other-team-a.example.com")}),
			allowedClasses: []string{"nginx"},
			hostPattern:    "*.{namespace}.example.com",
			errContains:    "does not match",
		},
		{
			name:           "wildcard namespace pattern rejects different namespace",
			cluster:        newCluster(nginxAnn, &rayv1.IngressOptions{Host: new("app.team-b.example.com")}),
			allowedClasses: []string{"nginx"},
			hostPattern:    "*.{namespace}.example.com",
			errContains:    "does not match",
		},
		{
			name:           "wildcard namespace pattern rejects trailing dot",
			cluster:        newCluster(nginxAnn, &rayv1.IngressOptions{Host: new("app.team-a.example.com.")}),
			allowedClasses: []string{"nginx"},
			hostPattern:    "*.{namespace}.example.com",
			errContains:    "not a valid hostname",
		},
		{
			name:           "wildcard namespace pattern rejects uppercase host",
			cluster:        newCluster(nginxAnn, &rayv1.IngressOptions{Host: new("App.team-a.example.com")}),
			allowedClasses: []string{"nginx"},
			hostPattern:    "*.{namespace}.example.com",
			errContains:    "not a valid hostname",
		},
		{
			name:           "wildcard namespace pattern rejects wildcard input host",
			cluster:        newCluster(nginxAnn, &rayv1.IngressOptions{Host: new("*.team-a.example.com")}),
			allowedClasses: []string{"nginx"},
			hostPattern:    "*.{namespace}.example.com",
			errContains:    "not a valid hostname",
		},
		{
			name:           "exact pattern with name and namespace accepts exact match",
			cluster:        newCluster(nginxAnn, &rayv1.IngressOptions{Host: new("my-cluster.team-a.example.com")}),
			allowedClasses: []string{"nginx"},
			hostPattern:    "{name}.{namespace}.example.com",
		},
		{
			name:           "exact pattern rejects subdomain",
			cluster:        newCluster(nginxAnn, &rayv1.IngressOptions{Host: new("sub.my-cluster.team-a.example.com")}),
			allowedClasses: []string{"nginx"},
			hostPattern:    "{name}.{namespace}.example.com",
			errContains:    "does not match",
		},
		{
			name: "concrete pattern accepts matching tls hosts",
			cluster: newCluster(nginxAnn, &rayv1.IngressOptions{
				Host: new("app.team-a.example.com"),
				TLS:  []networkingv1.IngressTLS{{Hosts: []string{"app.team-a.example.com", "dash.team-a.example.com"}, SecretName: "tls"}},
			}),
			allowedClasses: []string{"nginx"},
			hostPattern:    "*.{namespace}.example.com",
		},
		{
			name: "concrete pattern rejects mismatched tls host",
			cluster: newCluster(nginxAnn, &rayv1.IngressOptions{
				Host: new("app.team-a.example.com"),
				TLS:  []networkingv1.IngressTLS{{Hosts: []string{"app.team-a.example.com", "app.team-b.example.com"}, SecretName: "tls"}},
			}),
			allowedClasses: []string{"nginx"},
			hostPattern:    "*.{namespace}.example.com",
			errContains:    "tls[0].hosts[1]",
		},
		{
			name: "concrete pattern rejects wildcard tls host",
			cluster: newCluster(nginxAnn, &rayv1.IngressOptions{
				Host: new("app.team-a.example.com"),
				TLS:  []networkingv1.IngressTLS{{Hosts: []string{"*.team-a.example.com"}, SecretName: "tls"}},
			}),
			allowedClasses: []string{"nginx"},
			hostPattern:    "*.{namespace}.example.com",
			errContains:    "tls[0].hosts[0]",
		},
	}

	for _, tc := range testcases {
		t.Run(tc.name, func(t *testing.T) {
			err := ValidateIngressForPolicy(tc.cluster, tc.allowedClasses, tc.hostPattern)
			if tc.errContains != "" {
				require.ErrorContains(t, err, tc.errContains)
			} else {
				require.NoError(t, err)
			}
		})
	}
}
