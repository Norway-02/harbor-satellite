package state

import (
	"context"
	"errors"
	"time"

	"github.com/container-registry/harbor-satellite/internal/logger"
	"github.com/container-registry/harbor-satellite/pkg/config"
)

// ErrPeerUnavailable indicates that a peer could not provide the requested entity.
var ErrPeerUnavailable = errors.New("peer unavailable")

// PeerAcquireFunc attempts to acquire a single entity from a single peer.
// Returns nil if successful, error otherwise.
type PeerAcquireFunc func(ctx context.Context, peer string, entity Entity) error

// noopPeerAcquire is the default PeerAcquireFunc used when no real
// transport is configured. It always returns ErrPeerUnavailable,
// causing all entities to fall through to the fallback replicator.
func noopPeerAcquire(_ context.Context, _ string, _ Entity) error {
	return ErrPeerUnavailable
}

// PeerAwareReplicator wraps an existing Replicator and attempts peer acquisition
// before falling back to the wrapped replicator for any entities that could not
// be acquired from peers.
type PeerAwareReplicator struct {
	p2pCfg          config.P2PConfig
	fallback        Replicator
	acquireFromPeer PeerAcquireFunc
}

// NewPeerAwareReplicator creates a new PeerAwareReplicator.
// fallback must not be nil.
// If acquireFromPeer is nil, noopPeerAcquire is used.
func NewPeerAwareReplicator(
	cfg config.P2PConfig,
	fallback Replicator,
	acquireFromPeer PeerAcquireFunc,
) *PeerAwareReplicator {
	if acquireFromPeer == nil {
		acquireFromPeer = noopPeerAcquire
	}

	return &PeerAwareReplicator{
		p2pCfg:          cfg,
		fallback:        fallback,
		acquireFromPeer: acquireFromPeer,
	}
}

// Replicate attempts to acquire each entity from configured peers before
// falling back to the wrapped replicator for any entities that could not
// be acquired.
func (p *PeerAwareReplicator) Replicate(ctx context.Context, replicationEntities []Entity) error {
	if err := ctx.Err(); err != nil {
		return err
	}

	log := logger.FromContext(ctx)
	var fallbackEntities []Entity

	for _, entity := range replicationEntities {
		if err := ctx.Err(); err != nil {
			return err
		}

		acquired := p.acquireEntityFromPeers(ctx, entity)
		if !acquired {
			fallbackEntities = append(fallbackEntities, entity)
		} else {
			log.Debug().Str("entity", entity.GetName()).Msg("Entity acquired from peer")
		}
	}

	if len(fallbackEntities) > 0 {
		return p.fallback.Replicate(ctx, fallbackEntities)
	}

	return nil
}

// acquireEntityFromPeers tries each configured peer in order for a single entity.
// Returns true if the entity was successfully acquired from any peer.
func (p *PeerAwareReplicator) acquireEntityFromPeers(ctx context.Context, entity Entity) bool {
	log := logger.FromContext(ctx)

	var peerCtx context.Context
	var cancel context.CancelFunc

	if p.p2pCfg.TimeoutSeconds > 0 {
		peerCtx, cancel = context.WithTimeout(ctx, time.Duration(p.p2pCfg.TimeoutSeconds)*time.Second)
	} else {
		peerCtx, cancel = context.WithCancel(ctx)
	}
	defer cancel()

	for _, peer := range p.p2pCfg.Peers {
		if err := ctx.Err(); err != nil {
			return false
		}

		err := p.acquireFromPeer(peerCtx, peer, entity)
		if err == nil {
			return true
		}

		if ctx.Err() != nil {
			return false
		}

		log.Debug().
			Str("entity", entity.GetName()).
			Str("peer", peer).
			Err(err).
			Msg("Peer acquisition failed, trying next peer")
	}

	return false
}

// DeleteReplicationEntity delegates directly to the fallback replicator.
func (p *PeerAwareReplicator) DeleteReplicationEntity(ctx context.Context, replicationEntities []Entity) error {
	return p.fallback.DeleteReplicationEntity(ctx, replicationEntities)
}
