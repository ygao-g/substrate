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

package router

import (
	"fmt"
	"regexp"
	"slices"
	"strings"
	"testing"
	"time"

	bootstrapv3 "github.com/envoyproxy/go-control-plane/envoy/config/bootstrap/v3"
	clusterv3 "github.com/envoyproxy/go-control-plane/envoy/config/cluster/v3"
	corev3 "github.com/envoyproxy/go-control-plane/envoy/config/core/v3"
	listenerv3 "github.com/envoyproxy/go-control-plane/envoy/config/listener/v3"
	hcmv3 "github.com/envoyproxy/go-control-plane/envoy/extensions/filters/network/http_connection_manager/v3"
	tlsv3 "github.com/envoyproxy/go-control-plane/envoy/extensions/transport_sockets/tls/v3"
	matcherv3 "github.com/envoyproxy/go-control-plane/envoy/type/matcher/v3"
	"github.com/spf13/pflag"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protopath"
	"google.golang.org/protobuf/reflect/protorange"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/types/known/anypb"
	"google.golang.org/protobuf/types/known/durationpb"
	"sigs.k8s.io/yaml"

	"go.ate.dev/substrate/cmd/atenet/internal/router/ingress"
	"go.ate.dev/substrate/internal/testgolden"
)

// The standalone gateway configuration names its ext_proc server with two
// placeholders. The e2e fixture replaces them.
const (
	standaloneGatewayExtprocAddress = "${EXTPROC_ADDRESS}"
	standaloneGatewayExtprocID      = "${EXTPROC_SPIFFE_ID}"
	// standaloneGatewayIdentityDir is where a Pod mounts its pod identity
	// credential bundle and trust bundle, as atenet-router does.
	standaloneGatewayIdentityDir = "/run/podidentity.podcert.ate.dev"
	standaloneGatewayHTTPPort    = 8080
	standaloneGatewayGolden      = "standalone-gateway-envoy.golden"
	standaloneGatewayHeader      = "# Envoy configuration of a gateway that calls a standalone atenet ext_proc\n" +
		"# server in another Pod. TestStandaloneGatewayEnvoyGolden renders it from the\n" +
		"# xDS builders of this package. Refresh it with hack/verify-goldens.sh.\n"
)

// standaloneGatewayAddress returns a TCP socket address.
func standaloneGatewayAddress(host string, port uint32) *corev3.Address {
	return &corev3.Address{Address: &corev3.Address_SocketAddress{SocketAddress: &corev3.SocketAddress{
		Address:       host,
		PortSpecifier: &corev3.SocketAddress_PortValue{PortValue: port},
	}}}
}

// inlineTLSFiles returns a copy of the TLS transport socket ts that reads the
// certificate of cert and the CA bundle of trust from their files, with no
// SDS. Envoy merges the SAN matchers of ts with the CA bundle at run time, and
// the copy holds the merged form. edit, if set, changes the copy.
func inlineTLSFiles(t *testing.T, ts *corev3.TransportSocket, cert, trust *tlsv3.Secret, edit func(*tlsv3.UpstreamTlsContext)) *corev3.TransportSocket {
	t.Helper()
	var ctx tlsv3.UpstreamTlsContext
	if err := ts.GetTypedConfig().UnmarshalTo(&ctx); err != nil {
		t.Fatalf("unpacking the upstream TLS context: %v", err)
	}
	common := ctx.GetCommonTlsContext()
	// Envoy reads an inline file once. The directory watch applies only to a
	// secret that SDS delivers.
	common.TlsCertificateSdsSecretConfigs = nil
	common.TlsCertificates = []*tlsv3.TlsCertificate{{
		CertificateChain: cert.GetTlsCertificate().GetCertificateChain(),
		PrivateKey:       cert.GetTlsCertificate().GetPrivateKey(),
	}}
	validation := proto.Clone(common.GetCombinedValidationContext().GetDefaultValidationContext()).(*tlsv3.CertificateValidationContext)
	validation.TrustedCa = trust.GetValidationContext().GetTrustedCa()
	common.ValidationContextType = &tlsv3.CommonTlsContext_ValidationContext{ValidationContext: validation}
	if edit != nil {
		edit(&ctx)
	}
	return &corev3.TransportSocket{Name: ts.GetName(), ConfigType: &corev3.TransportSocket_TypedConfig{TypedConfig: newAny(&ctx)}}
}

// standaloneGatewayBootstrap returns the static Envoy configuration of a
// gateway that calls a standalone ext_proc server in another Pod. It is what
// the xDS server gives the Envoy of atenet-router with --upstream-connect=false,
// with these changes: no ADS, a plain HTTP listener, and an ext_proc cluster
// that reaches the server over mTLS. The listener ends no CONNECT tunnel, so
// its HTTP connection manager is the one of main_internal, without the filter
// that keeps the actor header across a tunnel.
func standaloneGatewayBootstrap(t *testing.T) *bootstrapv3.Bootstrap {
	t.Helper()
	x := NewXdsServer(0)
	x.SetUpstreamTls(standaloneGatewayIdentityDir+"/credential-bundle.pem", standaloneGatewayIdentityDir+"/trust-bundle.pem")
	x.SetUpstreamConnect(false)
	// The server sends a gateway no configuration, so the gateway sets the
	// timeout that newEnvoyXdsServer gives the Envoy of atenet-router.
	x.SetExtProcMessageTimeout(ingress.DefaultParkedRequestBudget + ingress.ExtProcTimeoutMargin)

	var hcm hcmv3.HttpConnectionManager
	if err := x.buildHcm("ingress_http", false).UnmarshalTo(&hcm); err != nil {
		t.Fatalf("unpacking the HTTP connection manager: %v", err)
	}
	hcm.RouteSpecifier = &hcmv3.HttpConnectionManager_RouteConfig{RouteConfig: x.buildRoutes()}
	listener := &listenerv3.Listener{
		Name:    "ingress_http",
		Address: standaloneGatewayAddress(WildcardIP, standaloneGatewayHTTPPort),
		// The IPv6 socket, as on the listeners of atenet-router: the kubelet
		// probes the Pod IP, which is IPv6 on an IPv6-only cluster.
		AdditionalAddresses: dualStackAdditionalAddresses(standaloneGatewayHTTPPort),
		FilterChains: []*listenerv3.FilterChain{{Filters: []*listenerv3.Filter{{
			Name:       "envoy.filters.network.http_connection_manager",
			ConfigType: &listenerv3.Filter_TypedConfig{TypedConfig: newAny(&hcm)},
		}}}},
	}

	extproc := x.buildCluster()
	extproc.ClusterDiscoveryType = &clusterv3.Cluster_Type{Type: clusterv3.Cluster_STRICT_DNS}
	// buildCluster dials loopback. This dial also has a DNS lookup and a TLS
	// handshake with another Pod, so it takes the timeout of the worker cluster.
	extproc.ConnectTimeout = durationpb.New(5 * time.Second)
	extproc.GetLoadAssignment().GetEndpoints()[0].GetLbEndpoints()[0].GetEndpoint().Address = standaloneGatewayAddress(standaloneGatewayExtprocAddress, 50051)
	cert, trust := x.buildUpstreamCertSecret(), x.buildUpstreamTrustSecret()
	extproc.TransportSocket = inlineTLSFiles(t, x.buildUpstreamTransportSocket(), cert, trust, func(ctx *tlsv3.UpstreamTlsContext) {
		common := ctx.GetCommonTlsContext()
		// The server has one fixed ID, so the gateway checks the whole ID.
		common.GetValidationContext().MatchTypedSubjectAltNames = []*tlsv3.SubjectAltNameMatcher{{
			SanType: tlsv3.SubjectAltNameMatcher_URI,
			Matcher: &matcherv3.StringMatcher{MatchPattern: &matcherv3.StringMatcher_Exact{Exact: standaloneGatewayExtprocID}},
		}}
		// The server accepts only TLS 1.3, and an Envoy client stops at TLS
		// 1.2 unless told otherwise.
		common.TlsParams = &tlsv3.TlsParameters{TlsMaximumProtocolVersion: tlsv3.TlsParameters_TLSv1_3}
	})

	actors := x.buildOriginalDstCluster()
	actors.TransportSocket = inlineTLSFiles(t, actors.GetTransportSocket(), cert, trust, nil)

	return &bootstrapv3.Bootstrap{
		Admin: &bootstrapv3.Admin{Address: standaloneGatewayAddress("127.0.0.1", 9901)},
		StaticResources: &bootstrapv3.Bootstrap_StaticResources{
			Listeners: []*listenerv3.Listener{listener},
			Clusters:  []*clusterv3.Cluster{extproc, actors},
		},
	}
}

// validateTypedConfigs validates each message that an Any under m holds.
// ValidateAll of m does not unpack an Any.
func validateTypedConfigs(m proto.Message) error {
	return protorange.Range(m.ProtoReflect(), func(p protopath.Values) error {
		value, ok := p.Index(-1).Value.Interface().(protoreflect.Message)
		if !ok {
			return nil
		}
		packed, ok := value.Interface().(*anypb.Any)
		if !ok {
			return nil
		}
		inner, err := packed.UnmarshalNew()
		if err != nil {
			return fmt.Errorf("%s: %w", p.Path, err)
		}
		if v, ok := inner.(interface{ ValidateAll() error }); ok {
			if err := v.ValidateAll(); err != nil {
				return fmt.Errorf("%s: %w", p.Path, err)
			}
		}
		return nil
	})
}

// renderStandaloneGateway returns the configuration as YAML with snake_case
// names and sorted keys.
func renderStandaloneGateway(t *testing.T) []byte {
	t.Helper()
	bootstrap := standaloneGatewayBootstrap(t)
	if err := bootstrap.ValidateAll(); err != nil {
		t.Fatalf("the configuration breaks a constraint of the Envoy API: %v", err)
	}
	if err := validateTypedConfigs(bootstrap); err != nil {
		t.Fatalf("a typed_config of the configuration breaks a constraint of the Envoy API: %v", err)
	}
	raw, err := protojson.MarshalOptions{UseProtoNames: true}.Marshal(bootstrap)
	if err != nil {
		t.Fatalf("marshaling the configuration: %v", err)
	}
	out, err := yaml.JSONToYAML(raw)
	if err != nil {
		t.Fatalf("converting the configuration to YAML: %v", err)
	}
	return append([]byte(standaloneGatewayHeader), out...)
}

// TestStandaloneGatewayEnvoyGolden keeps the Envoy configuration of the e2e
// gateway equal to what the xDS builders give the Envoy of atenet-router. A
// change of a builder fails here until hack/verify-goldens.sh refreshes the
// file.
func TestStandaloneGatewayEnvoyGolden(t *testing.T) {
	got := renderStandaloneGateway(t)
	want := testgolden.Check(t, standaloneGatewayGolden, got)

	// The file must load as a Bootstrap, with each typed_config resolved.
	asJSON, err := yaml.YAMLToJSON(want)
	if err != nil {
		t.Fatalf("converting %s to JSON: %v", standaloneGatewayGolden, err)
	}
	var loaded bootstrapv3.Bootstrap
	if err := protojson.Unmarshal(asJSON, &loaded); err != nil {
		t.Fatalf("%s does not load as an Envoy Bootstrap: %v", standaloneGatewayGolden, err)
	}
	for _, placeholder := range []string{standaloneGatewayExtprocAddress, standaloneGatewayExtprocID} {
		if count := strings.Count(string(want), placeholder); count != 1 {
			t.Errorf("%s holds %s %d times, want 1", standaloneGatewayGolden, placeholder, count)
		}
	}
}

// The fixtures of the e2e suite internal/e2e/suites/standaloneextproc that
// this package keeps in step with its code.
const (
	standaloneExtprocFixturePath = "../../../../internal/e2e/fixtures/standaloneextproc/standalone-extproc.yaml.tmpl"
	envoyGatewayFixturePath      = "../../../../internal/e2e/fixtures/standaloneextproc/envoy-gateway.yaml.tmpl"
)

// TestStandaloneExtprocFixtureIsValid checks that the router accepts the
// flags of the e2e fixture of a standalone server. A flag that the binary
// drops or a new startup check would otherwise show only as a server that
// does not start in the e2e cluster.
func TestStandaloneExtprocFixtureIsValid(t *testing.T) {
	containers := findDeployment(t, standaloneExtprocFixturePath, "${NAME}").Spec.Template.Spec.Containers
	if len(containers) != 1 {
		t.Fatalf("the fixture has %d containers, want 1: a standalone server has no proxy in its Pod", len(containers))
	}
	container := containers[0]
	if len(container.Args) == 0 || container.Args[0] != "router" {
		t.Fatalf("the args of the fixture are %v; they should invoke the router subcommand", container.Args)
	}
	fill := strings.NewReplacer(
		"${NAMESPACE}", "test",
		"${ALLOWED_CALLER_IDS}", "spiffe://cluster.local/ns/test/sa/gateway",
		"${ATEAPI_ADDRESS}", "dns:///api.ate-system.svc:443",
	)
	var args []string
	for _, arg := range container.Args[1:] {
		// --preview is a flag of the root command.
		if arg == "${PREVIEW_ARG}" {
			continue
		}
		args = append(args, fill.Replace(arg))
	}

	var cfg routerConfig
	fs := pflag.NewFlagSet("router", pflag.ContinueOnError)
	bindRouterFlags(fs, &cfg)
	if err := fs.Parse(args); err != nil {
		t.Fatalf("the flags of the fixture are not ones the binary accepts: %v", err)
	}
	if err := cfg.validate(); err != nil {
		t.Fatalf("the router would refuse the flags of the fixture: %v", err)
	}
	if got := cfg.atenetRouter(); got != atenetRouterStandalone {
		t.Errorf("the fixture runs the dataplane %q, want %q", got, atenetRouterStandalone)
	}
	// A gateway in another Pod does not reach a loopback address.
	if cfg.ExtprocAddr != "" {
		t.Errorf("--extproc-address=%q, want an empty value, which binds each interface", cfg.ExtprocAddr)
	}
	var mounts []string
	for _, m := range container.VolumeMounts {
		mounts = append(mounts, m.MountPath)
	}
	for flag, file := range map[string]string{
		"--extproc-credential-bundle": cfg.ExtprocAuth.CredentialBundle,
		"--extproc-client-ca-file":    cfg.ExtprocAuth.ClientCAFile,
		"--ateapi-ca-file":            cfg.Auth.AteapiCAFile,
		"--ateapi-client-cert":        cfg.Auth.AteapiClientCertPath,
	} {
		if !slices.ContainsFunc(mounts, func(dir string) bool { return strings.HasPrefix(file, dir+"/") }) {
			t.Errorf("%s=%s is not under any of the mounts %v of the container", flag, file, mounts)
		}
	}
}

// TestEnvoyGatewayFixtureMountsItsFiles checks that the Pod of the e2e Envoy
// gateway mounts each file that its configuration names.
func TestEnvoyGatewayFixtureMountsItsFiles(t *testing.T) {
	containers := findDeployment(t, envoyGatewayFixturePath, "${NAME}").Spec.Template.Spec.Containers
	if len(containers) != 1 {
		t.Fatalf("the fixture has %d containers, want 1", len(containers))
	}
	var mounts []string
	for _, m := range containers[0].VolumeMounts {
		mounts = append(mounts, m.MountPath)
	}
	files := regexp.MustCompile(`(?m)^\s*filename: (\S+)$`).FindAllStringSubmatch(string(renderStandaloneGateway(t)), -1)
	if len(files) == 0 {
		t.Fatal("the configuration names no file; this test is checking nothing")
	}
	for _, match := range files {
		if !slices.ContainsFunc(mounts, func(dir string) bool { return strings.HasPrefix(match[1], dir+"/") }) {
			t.Errorf("the configuration reads %s, which is not under any of the mounts %v of the container", match[1], mounts)
		}
	}
}
