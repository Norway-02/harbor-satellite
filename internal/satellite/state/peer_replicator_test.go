package state

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/container-registry/harbor-satellite/pkg/config"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// mockReplicator is a simple mock that implements the Replicator interface.
type mockReplicator struct {
	replicateCalled      bool
	deleteCalled         bool
	entitiesReplicated   []Entity
	entitiesDeleted      []Entity
	replicateReturnError error
	deleteReturnError    error
}

func (m *mockReplicator) Replicate(ctx context.Context, entities []Entity) error {
	m.replicateCalled = true
	m.entitiesReplicated = entities
	return m.replicateReturnError
}

func (m *mockReplicator) DeleteReplicationEntity(ctx context.Context, entities []Entity) error {
	m.deleteCalled = true
	m.entitiesDeleted = entities
	return m.deleteReturnError
}

// --- Constructor tests ---

func TestNewPeerAwareReplicator(t *testing.T) {
	t.Run("successfully creates replicator with acquire func", func(t *testing.T) {
		mockFallback := &mockReplicator{}
		p2pCfg := config.P2PConfig{
			Enabled:            true,
			Peers:              []string{"http://10.0.0.1"},
			AcquisitionTimeout: 30 * time.Second,
		}

		called := false
		acquire := func(_ context.Context, _ string, _ Entity) error {
			called = true
			return nil
		}

		r := NewPeerAwareReplicator(p2pCfg, mockFallback, acquire)

		assert.NotNil(t, r)
		assert.Equal(t, p2pCfg, r.p2pCfg)
		assert.Equal(t, mockFallback, r.fallback)
		assert.NotNil(t, r.acquireFromPeer)

		// Verify the injected function is used
		_ = r.acquireFromPeer(context.Background(), "", Entity{})
		assert.True(t, called)
	})
}

func TestNewPeerAwareReplicator_NilAcquireFunc(t *testing.T) {
	mockFallback := &mockReplicator{}
	p2pCfg := config.P2PConfig{
		Enabled:        true,
		Peers:          []string{"http://10.0.0.1"},
		TimeoutSeconds: 30,
	}

	r := NewPeerAwareReplicator(p2pCfg, mockFallback, nil)

	require.NotNil(t, r)
	assert.NotNil(t, r.acquireFromPeer)

	// noopPeerAcquire should return ErrPeerUnavailable
	err := r.acquireFromPeer(context.Background(), "peer", Entity{})
	assert.ErrorIs(t, err, ErrPeerUnavailable)

	// When Replicate is called, all entities should fall back
	entities := []Entity{
		{Name: "image1", Repository: "library", Tag: "latest"},
	}
	err = r.Replicate(context.Background(), entities)
	assert.NoError(t, err)
	assert.True(t, mockFallback.replicateCalled)
	assert.Equal(t, entities, mockFallback.entitiesReplicated)
}

// --- Orchestration tests ---

func TestPeerAwareReplicator_AllPeersSucceed(t *testing.T) {
	mockFallback := &mockReplicator{}
	p2pCfg := config.P2PConfig{
		Enabled: true,
		Peers:   []string{"http://peer1", "http://peer2"},
	}

	acquire := func(_ context.Context, _ string, _ Entity) error {
		return nil // always succeed
	}

	r := NewPeerAwareReplicator(p2pCfg, mockFallback, acquire)

	entities := []Entity{
		{Name: "img1", Repository: "lib", Tag: "v1"},
		{Name: "img2", Repository: "lib", Tag: "v2"},
	}

	err := r.Replicate(context.Background(), entities)
	assert.NoError(t, err)
	assert.False(t, mockFallback.replicateCalled, "fallback should not be called when all peers succeed")
}

func TestPeerAwareReplicator_AllPeersFail(t *testing.T) {
	mockFallback := &mockReplicator{}
	p2pCfg := config.P2PConfig{
		Enabled: true,
		Peers:   []string{"http://peer1", "http://peer2"},
	}

	acquire := func(_ context.Context, _ string, _ Entity) error {
		return errors.New("connection refused")
	}

	r := NewPeerAwareReplicator(p2pCfg, mockFallback, acquire)

	entities := []Entity{
		{Name: "img1", Repository: "lib", Tag: "v1"},
		{Name: "img2", Repository: "lib", Tag: "v2"},
	}

	err := r.Replicate(context.Background(), entities)
	assert.NoError(t, err)
	assert.True(t, mockFallback.replicateCalled)
	assert.Equal(t, entities, mockFallback.entitiesReplicated)
}

func TestPeerAwareReplicator_PartialSuccess(t *testing.T) {
	mockFallback := &mockReplicator{}
	p2pCfg := config.P2PConfig{
		Enabled: true,
		Peers:   []string{"http://peer1"},
	}

	// Only img1 can be acquired from peers
	acquire := func(_ context.Context, _ string, entity Entity) error {
		if entity.Name == "img1" {
			return nil
		}
		return errors.New("not found")
	}

	r := NewPeerAwareReplicator(p2pCfg, mockFallback, acquire)

	entities := []Entity{
		{Name: "img1", Repository: "lib", Tag: "v1"},
		{Name: "img2", Repository: "lib", Tag: "v2"},
		{Name: "img3", Repository: "lib", Tag: "v3"},
	}

	err := r.Replicate(context.Background(), entities)
	assert.NoError(t, err)
	assert.True(t, mockFallback.replicateCalled)
	// Only img2 and img3 should fall back
	assert.Equal(t, []Entity{
		{Name: "img2", Repository: "lib", Tag: "v2"},
		{Name: "img3", Repository: "lib", Tag: "v3"},
	}, mockFallback.entitiesReplicated)
}

func TestPeerAwareReplicator_SecondPeerSucceeds(t *testing.T) {
	mockFallback := &mockReplicator{}
	p2pCfg := config.P2PConfig{
		Enabled: true,
		Peers:   []string{"http://peer1", "http://peer2"},
	}

	peerAttempts := []string{}
	acquire := func(_ context.Context, peer string, _ Entity) error {
		peerAttempts = append(peerAttempts, peer)
		if peer == "http://peer2" {
			return nil
		}
		return errors.New("peer1 failed")
	}

	r := NewPeerAwareReplicator(p2pCfg, mockFallback, acquire)

	entities := []Entity{
		{Name: "img1", Repository: "lib", Tag: "v1"},
	}

	err := r.Replicate(context.Background(), entities)
	assert.NoError(t, err)
	assert.False(t, mockFallback.replicateCalled, "fallback should not be called when second peer succeeds")
	assert.Equal(t, []string{"http://peer1", "http://peer2"}, peerAttempts)
}

func TestPeerAwareReplicator_FallbackError(t *testing.T) {
	fallbackErr := errors.New("fallback replication failed")
	mockFallback := &mockReplicator{replicateReturnError: fallbackErr}
	p2pCfg := config.P2PConfig{
		Enabled: true,
		Peers:   []string{"http://peer1"},
	}

	acquire := func(_ context.Context, _ string, _ Entity) error {
		return errors.New("peer unavailable")
	}

	r := NewPeerAwareReplicator(p2pCfg, mockFallback, acquire)

	entities := []Entity{
		{Name: "img1", Repository: "lib", Tag: "v1"},
	}

	err := r.Replicate(context.Background(), entities)
	assert.ErrorIs(t, err, fallbackErr)
	assert.True(t, mockFallback.replicateCalled)
}

func TestPeerAwareReplicator_ContextCancellation(t *testing.T) {
	mockFallback := &mockReplicator{}
	p2pCfg := config.P2PConfig{
		Enabled: true,
		Peers:   []string{"http://peer1", "http://peer2"},
	}

	ctx, cancel := context.WithCancel(context.Background())

	peerAttempts := 0
	acquire := func(_ context.Context, _ string, _ Entity) error {
		peerAttempts++
		// Cancel context after first attempt
		cancel()
		return errors.New("peer failed")
	}

	r := NewPeerAwareReplicator(p2pCfg, mockFallback, acquire)

	entities := []Entity{
		{Name: "img1", Repository: "lib", Tag: "v1"},
		{Name: "img2", Repository: "lib", Tag: "v2"},
	}

	err := r.Replicate(ctx, entities)
	assert.Error(t, err)
	assert.Equal(t, context.Canceled, err)
	assert.False(t, mockFallback.replicateCalled, "fallback should not be called after cancellation")
	assert.Equal(t, 1, peerAttempts, "should stop after context is cancelled")
}

func TestPeerAwareReplicator_Timeout(t *testing.T) {
	mockFallback := &mockReplicator{}
	p2pCfg := config.P2PConfig{
		Enabled:        true,
		Peers:          []string{"http://peer1"},
		TimeoutSeconds: 1,
	}

	acquire := func(ctx context.Context, _ string, _ Entity) error {
		// Verify the context has a deadline
		deadline, ok := ctx.Deadline()
		assert.True(t, ok, "context should have a deadline from TimeoutSeconds")
		assert.WithinDuration(t, time.Now().Add(1*time.Second), deadline, 500*time.Millisecond)
		return errors.New("peer failed")
	}

	r := NewPeerAwareReplicator(p2pCfg, mockFallback, acquire)

	entities := []Entity{
		{Name: "img1", Repository: "lib", Tag: "v1"},
	}

	err := r.Replicate(context.Background(), entities)
	assert.NoError(t, err)
	assert.True(t, mockFallback.replicateCalled)
}

func TestPeerAwareReplicator_DeleteDelegatesToFallback(t *testing.T) {
	mockFallback := &mockReplicator{}
	p2pCfg := config.P2PConfig{Enabled: true, Peers: []string{"http://peer1"}}

	r := NewPeerAwareReplicator(p2pCfg, mockFallback, nil)

	entities := []Entity{
		{Name: "img1", Repository: "lib", Tag: "v1"},
	}

	err := r.DeleteReplicationEntity(context.Background(), entities)
	assert.NoError(t, err)
	assert.True(t, mockFallback.deleteCalled)
	assert.Equal(t, entities, mockFallback.entitiesDeleted)
}
