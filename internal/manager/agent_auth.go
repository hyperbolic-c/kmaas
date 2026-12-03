package manager

import (
	"context"
	"errors"
	"fmt"
	"strings"

	authv1 "k8s.io/api/authentication/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"
)

const (
	DefaultAgentAudience       = "maas-manager"
	DefaultAgentNamespace      = "maas-system"
	DefaultAgentServiceAccount = "maas-agent"
	HeaderAgentPodName         = "X-Maas-Agent-Pod"
)

var (
	// ErrAgentUnauthorized indicates an invalid or unauthenticated agent token.
	ErrAgentUnauthorized = errors.New("agent unauthorized")
	// ErrAgentNodeForbidden indicates a valid agent attempted to report for a different node.
	ErrAgentNodeForbidden = errors.New("agent identity is not authorized for target node")
)

// AgentAuthenticator verifies that an inbound hardware report comes from an authentic
// maas-agent identity bound to targetNode.
type AgentAuthenticator interface {
	AuthenticateAgent(ctx context.Context, bearerToken, podName, targetNode string) error
}

// KubeAgentAuthenticator verifies projected Kubernetes ServiceAccount tokens via TokenReview
// and binds the caller cryptographically to the Pod's scheduled spec.nodeName (C1).
type KubeAgentAuthenticator struct {
	client           kubernetes.Interface
	agentNamespace   string
	agentServiceAcct string
	expectedAudience string
	expectedUsername string
}

// NewKubeAgentAuthenticator constructs a node-bound Kubernetes TokenReview authenticator.
func NewKubeAgentAuthenticator(client kubernetes.Interface, agentNamespace, agentServiceAccount, audience string) *KubeAgentAuthenticator {
	if strings.TrimSpace(agentNamespace) == "" {
		agentNamespace = DefaultAgentNamespace
	}
	if strings.TrimSpace(agentServiceAccount) == "" {
		agentServiceAccount = DefaultAgentServiceAccount
	}
	if strings.TrimSpace(audience) == "" {
		audience = DefaultAgentAudience
	}
	return &KubeAgentAuthenticator{
		client:           client,
		agentNamespace:   agentNamespace,
		agentServiceAcct: agentServiceAccount,
		expectedAudience: audience,
		expectedUsername: fmt.Sprintf("system:serviceaccount:%s:%s", agentNamespace, agentServiceAccount),
	}
}

// AuthenticateAgent validates the projected SA token via TokenReview and ensures the
// caller's Pod belongs to the target node (preventing Node A from spoofing Node B).
func (a *KubeAgentAuthenticator) AuthenticateAgent(ctx context.Context, bearerToken, podName, targetNode string) error {
	if strings.TrimSpace(bearerToken) == "" {
		return ErrAgentUnauthorized
	}

	review, err := a.client.AuthenticationV1().TokenReviews().Create(ctx, &authv1.TokenReview{
		Spec: authv1.TokenReviewSpec{
			Token:     bearerToken,
			Audiences: []string{a.expectedAudience},
		},
	}, metav1.CreateOptions{})
	if err != nil {
		return fmt.Errorf("%w: tokenreview failed: %v", ErrAgentUnauthorized, err)
	}
	if !review.Status.Authenticated || review.Status.User.Username != a.expectedUsername {
		return ErrAgentUnauthorized
	}

	// Prefer the pod name cryptographically embedded by K8s in TokenReview extra claims
	// ("authentication.kubernetes.io/pod-name"), falling back to X-Maas-Agent-Pod header.
	resolvedPod := ""
	if extra := review.Status.User.Extra; extra != nil {
		if vals := extra["authentication.kubernetes.io/pod-name"]; len(vals) > 0 && strings.TrimSpace(vals[0]) != "" {
			resolvedPod = strings.TrimSpace(vals[0])
		}
	}
	if resolvedPod == "" {
		resolvedPod = strings.TrimSpace(podName)
	}
	if resolvedPod == "" {
		return fmt.Errorf("%w: missing pod identity for node binding", ErrAgentNodeForbidden)
	}

	// If header was also supplied, ensure it matches the token-bound pod claim.
	if hdr := strings.TrimSpace(podName); hdr != "" && hdr != resolvedPod {
		return fmt.Errorf("%w: pod header %q does not match token claim %q", ErrAgentNodeForbidden, hdr, resolvedPod)
	}

	pod, err := a.client.CoreV1().Pods(a.agentNamespace).Get(ctx, resolvedPod, metav1.GetOptions{})
	if err != nil {
		return fmt.Errorf("%w: get agent pod %s/%s: %v", ErrAgentNodeForbidden, a.agentNamespace, resolvedPod, err)
	}
	if pod.Spec.ServiceAccountName != a.agentServiceAcct {
		return fmt.Errorf("%w: pod %s/%s serviceAccount mismatch", ErrAgentNodeForbidden, a.agentNamespace, resolvedPod)
	}
	if pod.Spec.NodeName == "" || pod.Spec.NodeName != targetNode {
		return fmt.Errorf("%w: pod %s/%s runs on node %q, not %q",
			ErrAgentNodeForbidden, a.agentNamespace, resolvedPod, pod.Spec.NodeName, targetNode)
	}

	return nil
}
