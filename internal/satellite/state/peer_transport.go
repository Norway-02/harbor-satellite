package state

import (
	"context"
	"fmt"

	"github.com/container-registry/harbor-satellite/internal/logger"
	"github.com/google/go-containerregistry/pkg/authn"
	"github.com/google/go-containerregistry/pkg/name"
	"github.com/google/go-containerregistry/pkg/v1/mutate"
	"github.com/google/go-containerregistry/pkg/v1/remote"
	"github.com/google/go-containerregistry/pkg/v1/types"
)

// PeerTransport implements the OCI transport logic required to acquire entities from peers.
// It is designed to be injected into PeerAwareReplicator via the PeerAcquireFunc.
type PeerTransport struct {
	remoteRegistryURL string
	remoteUsername    string
	remotePassword    string
	peerUsername      string
	peerPassword      string
	useUnsecure       bool
}

// NewPeerTransport creates a new PeerTransport.
func NewPeerTransport(remoteURL, remoteUsername, remotePassword, peerUsername, peerPassword string, useUnsecure bool) *PeerTransport {
	return &PeerTransport{
		remoteRegistryURL: remoteURL,
		remoteUsername:    remoteUsername,
		remotePassword:    remotePassword,
		peerUsername:      peerUsername,
		peerPassword:      peerPassword,
		useUnsecure:       useUnsecure,
	}
}

// Acquire fetches the specified entity from the peer registry and pushes it to the local destination registry.
// It returns nil on successful acquisition. Errors indicate the peer could not fulfill the request.
func (p *PeerTransport) Acquire(ctx context.Context, peerURL string, entity Entity) error {
	if err := ctx.Err(); err != nil {
		return err
	}

	log := logger.FromContext(ctx)

	peerAuth := authn.FromConfig(authn.AuthConfig{
		Username: p.peerUsername,
		Password: p.peerPassword,
	})

	destAuth := authn.FromConfig(authn.AuthConfig{
		Username: p.remoteUsername,
		Password: p.remotePassword,
	})

	var nameOpts []name.Option
	if p.useUnsecure {
		nameOpts = append(nameOpts, name.Insecure)
	}

	peerOpts := []remote.Option{remote.WithAuth(peerAuth), remote.WithContext(ctx)}
	destOpts := []remote.Option{remote.WithAuth(destAuth), remote.WithContext(ctx)}

	peerRefStr := fmt.Sprintf("%s/%s/%s:%s", peerURL, entity.GetRepository(), entity.GetName(), entity.GetTag())
	destRefStr := fmt.Sprintf("%s/%s/%s:%s", p.remoteRegistryURL, entity.GetRepository(), entity.GetName(), entity.GetTag())

	peerRef, err := name.ParseReference(peerRefStr, nameOpts...)
	if err != nil {
		return fmt.Errorf("parse peer ref %s: %w", peerRefStr, err)
	}

	destRef, err := name.ParseReference(destRefStr, nameOpts...)
	if err != nil {
		return fmt.Errorf("parse dest ref %s: %w", destRefStr, err)
	}

	// Fetch image descriptor from peer
	desc, err := remote.Get(peerRef, peerOpts...)
	if err != nil {
		return fmt.Errorf("get peer artifact: %w", err)
	}

	// Resolve the image. This matches BasicReplicator's artifact handling,
	// ensuring consistent behavior with the existing replication pipeline.
	img, err := desc.Image()
	if err != nil {
		return fmt.Errorf("resolve peer image: %w", err)
	}

	// Mutate to OCI schema to match expected local registry behavior.
	ociImage := mutate.MediaType(img, types.OCIManifestSchema1)

	// Stream the artifact to the destination registry
	if err := remote.Write(destRef, ociImage, destOpts...); err != nil {
		return fmt.Errorf("write artifact to destination: %w", err)
	}

	log.Debug().
		Str("entity", entity.GetName()).
		Str("peer", peerURL).
		Msg("Successfully acquired artifact from peer")

	return nil
}
