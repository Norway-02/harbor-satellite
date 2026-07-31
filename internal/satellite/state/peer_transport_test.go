package state

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/google/go-containerregistry/pkg/name"
	"github.com/google/go-containerregistry/pkg/registry"
	"github.com/google/go-containerregistry/pkg/v1/mutate"
	"github.com/google/go-containerregistry/pkg/v1/random"
	"github.com/google/go-containerregistry/pkg/v1/remote"
	"github.com/google/go-containerregistry/pkg/v1/types"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestPeerTransport_Acquire_Integration(t *testing.T) {
	// 1. Spin up two in-memory OCI registries: one for the peer, one for local destination.
	peerReg := httptest.NewServer(registry.New())
	defer peerReg.Close()

	localReg := httptest.NewServer(registry.New())
	defer localReg.Close()

	// 2. Generate a random image and push it to the peer registry.
	img, err := random.Image(1024, 2)
	require.NoError(t, err)

	peerRefStr := peerReg.URL[7:] + "/library/test-image:latest" // strip http://
	peerRef, err := name.ParseReference(peerRefStr)
	require.NoError(t, err)
	err = remote.Write(peerRef, img)
	require.NoError(t, err)

	// mutate.MediaType is used by PeerTransport, so the final digest will match the OCI-mutated image
	ociImg := mutate.MediaType(img, types.OCIManifestSchema1)
	expectedDigest, err := ociImg.Digest()
	require.NoError(t, err)

	// 3. Set up PeerTransport
	transport := NewPeerTransport(
		localReg.URL[7:], // remoteURL (local destination for replicator)
		"",               // no auth for in-memory registry
		"",
		"", // no auth for peer
		"",
		false,
	)

	entity := Entity{
		Name:       "test-image",
		Repository: "library",
		Tag:        "latest",
		Digest:     expectedDigest.String(),
	}

	// 4. Test Acquisition
	err = transport.Acquire(context.Background(), peerReg.URL[7:], entity)
	assert.NoError(t, err)

	// 5. Verify the image exists in the local registry with the exact same digest
	localRefStr := localReg.URL[7:] + "/library/test-image:latest"
	localRef, err := name.ParseReference(localRefStr)
	require.NoError(t, err)

	localDesc, err := remote.Head(localRef)
	require.NoError(t, err)
	assert.Equal(t, expectedDigest, localDesc.Digest)

	// 6. Test Repeated Acquisition (should succeed without error)
	err = transport.Acquire(context.Background(), peerReg.URL[7:], entity)
	assert.NoError(t, err)
}

func TestPeerTransport_Acquire_MissingArtifact(t *testing.T) {
	peerReg := httptest.NewServer(registry.New())
	defer peerReg.Close()

	localReg := httptest.NewServer(registry.New())
	defer localReg.Close()

	transport := NewPeerTransport(localReg.URL[7:], "", "", "", "", false)

	entity := Entity{
		Name:       "non-existent",
		Repository: "library",
		Tag:        "latest",
	}

	err := transport.Acquire(context.Background(), peerReg.URL[7:], entity)
	assert.Error(t, err)
	assert.Contains(t, err.Error(), "get peer artifact")
	assert.Contains(t, err.Error(), "NAME_UNKNOWN")
}

func TestPeerTransport_Acquire_UnauthorizedPeer(t *testing.T) {
	// Create a mock server that returns 401 Unauthorized
	var mockPeer *httptest.Server
	mockPeer = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("WWW-Authenticate", fmt.Sprintf(`Bearer realm="%s/token",service="harbor-registry"`, mockPeer.URL))
		w.WriteHeader(http.StatusUnauthorized)
	}))
	defer mockPeer.Close()

	localReg := httptest.NewServer(registry.New())
	defer localReg.Close()

	transport := NewPeerTransport(localReg.URL[7:], "", "", "", "", false)

	entity := Entity{
		Name:       "test-image",
		Repository: "library",
		Tag:        "latest",
	}

	err := transport.Acquire(context.Background(), mockPeer.URL[7:], entity)
	assert.Error(t, err)
	assert.Contains(t, err.Error(), "get peer artifact")
	assert.Contains(t, err.Error(), "Unauthorized")
}

func TestPeerTransport_Acquire_ContextCancellation(t *testing.T) {
	peerReg := httptest.NewServer(registry.New())
	defer peerReg.Close()

	localReg := httptest.NewServer(registry.New())
	defer localReg.Close()

	// Push an image so it actually tries to fetch it
	img, err := random.Image(1024, 1)
	require.NoError(t, err)
	peerRefStr := peerReg.URL[7:] + "/library/test-image:latest"
	peerRef, err := name.ParseReference(peerRefStr)
	require.NoError(t, err)
	err = remote.Write(peerRef, img)
	require.NoError(t, err)

	transport := NewPeerTransport(localReg.URL[7:], "", "", "", "", false)
	entity := Entity{
		Name:       "test-image",
		Repository: "library",
		Tag:        "latest",
	}

	// Cancel context immediately
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	err = transport.Acquire(ctx, peerReg.URL[7:], entity)
	assert.Error(t, err)
	assert.Equal(t, context.Canceled, err)
}

func TestPeerTransport_Acquire_InvalidReference(t *testing.T) {
	transport := NewPeerTransport("invalid destination url !!", "", "", "", "", false)

	entity := Entity{
		Name:       "test-image",
		Repository: "library",
		Tag:        "latest",
	}

	err := transport.Acquire(context.Background(), "invalid peer url !!", entity)
	assert.Error(t, err)
	assert.Contains(t, err.Error(), "parse peer ref")
}
