package processor

import (
	"context"
	"errors"
	"log"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/qubic/go-archiver-v2/db"
	"github.com/qubic/go-archiver-v2/metrics"
	"github.com/qubic/go-archiver-v2/network"
	"github.com/qubic/go-archiver-v2/validator"
	qubic "github.com/qubic/go-node-connector/v2"
	"github.com/qubic/go-node-connector/v2/types"
	"github.com/stretchr/testify/require"
)

type TestPool struct {
	client network.QubicClient
}

func (t *TestPool) Get() (network.QubicClient, error) {
	return t.client, nil
}

func (t *TestPool) Put(_ network.QubicClient) error {
	log.Println("Returning client")
	return nil
}

func (t *TestPool) Close(_ network.QubicClient) error {
	log.Println("Closing client")
	return nil
}

type TestValidator struct{}

func (t TestValidator) Validate(_ context.Context, _ *db.PebbleStore, _ validator.Clients, epoch uint16, tickNumber uint32) error {
	log.Printf("Mock validated tick [%d] in epoch [%d].", tickNumber, epoch)
	return nil
}

type FailingValidator struct{}

func (f FailingValidator) Validate(_ context.Context, _ *db.PebbleStore, _ validator.Clients, _ uint16, _ uint32) error {
	return errors.New("validation failed")
}

type TrackingPool struct {
	client      network.QubicClient
	putCalled   int
	closeCalled int
}

func (t *TrackingPool) Get() (network.QubicClient, error) {
	return t.client, nil
}

func (t *TrackingPool) Put(_ network.QubicClient) error {
	t.putCalled++
	return nil
}

func (t *TrackingPool) Close(_ network.QubicClient) error {
	t.closeCalled++
	return nil
}

type TestClient struct {
	epoch         uint16
	tick          uint32
	InitialTick   uint32
	alignedVotes  uint16
	prefetchFn    func(startTick, nrTicks uint32) (qubic.PrefetchResult, error)
	prefetchCalls int
	tickInfoCalls int
	// tickInfoDelay simulates the node round-trip of GetTickInfo.
	tickInfoDelay time.Duration
}

func (t *TestClient) GetIssuedAssets(_ context.Context, _ string) (types.IssuedAssets, error) {
	panic("implement me")
}

func (t *TestClient) GetPossessedAssets(_ context.Context, _ string) (types.PossessedAssets, error) {
	panic("implement me")
}

func (t *TestClient) GetOwnedAssets(_ context.Context, _ string) (types.OwnedAssets, error) {
	panic("implement me")
}

func (t *TestClient) GetIdentity(_ context.Context, _ string) (types.AddressInfo, error) {
	panic("implement me")
}

func (t *TestClient) GetTickInfo(_ context.Context) (types.TickInfo, error) {
	t.tickInfoCalls++
	if t.tickInfoDelay > 0 {
		time.Sleep(t.tickInfoDelay)
	}
	votes := t.alignedVotes
	if votes == 0 {
		votes = 500
	}
	return types.TickInfo{
		Epoch:                t.epoch,
		Tick:                 t.tick,
		NumberOfAlignedVotes: votes,
		InitialTick:          t.InitialTick,
	}, nil
}

func (t *TestClient) GetSystemInfo(_ context.Context) (types.SystemInfo, error) {
	panic("implement me")
}

func (t *TestClient) GetTxStatus(_ context.Context, _ uint32) (types.TransactionStatus, error) {
	panic("implement me")
}

func (t *TestClient) GetTickData(_ context.Context, _ uint32) (types.TickData, error) {
	panic("implement me")
}

func (t *TestClient) GetTickTransactions(_ context.Context, _ uint32) (types.Transactions, error) {
	panic("implement me")
}

func (t *TestClient) SendRawTransaction(_ context.Context, _ []byte) error {
	panic("implement me")
}

func (t *TestClient) GetQuorumVotes(_ context.Context, _ uint32) (types.QuorumVotes, error) {
	panic("implement me")
}

func (t *TestClient) GetComputors(_ context.Context) (types.Computors, error) {
	panic("implement me")
}

func (t *TestClient) PrefetchTicks(_ context.Context, startTick, nrTicks uint32) (qubic.PrefetchResult, error) {
	t.prefetchCalls++
	if t.prefetchFn != nil {
		return t.prefetchFn(startTick, nrTicks)
	}
	panic("implement me")
}

func (t *TestClient) QuerySmartContract(_ context.Context, _ qubic.RequestContractFunction, _ []byte) (types.SmartContractData, error) {
	panic("implement me")
}

func (t *TestClient) GetAssetPossessionsByFilter(_ context.Context, _, _, _, _ string, _, _ uint16) (types.AssetPossessions, error) {
	panic("implement me")
}

func (t *TestClient) GetAssetOwnershipsByFilter(_ context.Context, _, _, _ string, _ uint16) (types.AssetOwnerships, error) {
	panic("implement me")
}

func (t *TestClient) GetAssetIssuancesByFilter(_ context.Context, _, _ string) (types.AssetIssuances, error) {
	panic("implement me")
}

func (t *TestClient) GetAssetIssuancesByUniverseIndex(_ context.Context, _ uint32) (types.AssetIssuances, error) {
	panic("implement me")
}

func (t *TestClient) GetAssetOwnershipsByUniverseIndex(_ context.Context, _ uint32) (types.AssetOwnerships, error) {
	panic("implement me")
}

func (t *TestClient) GetAssetPossessionsByUniverseIndex(_ context.Context, _ uint32) (types.AssetPossessions, error) {
	panic("implement me")
}

func (t *TestClient) Close() error {
	log.Println("Closing client")
	return nil
}

var (
	dummyMetrics = metrics.NewProcessingMetrics(prometheus.DefaultRegisterer.(*prometheus.Registry), "")
)

func TestProcessor_processOneByOne(t *testing.T) {
	client := &TestClient{
		epoch:       42,
		tick:        101,
		InitialTick: 100,
	}
	clientPool := &TestPool{
		client: client,
	}
	testDir := t.TempDir()
	dataPool, err := db.NewDatabasePool(testDir, 5)
	require.NoError(t, err)

	processor := NewProcessor(clientPool, dataPool, &TestValidator{}, Config{ProcessTickTimeout: time.Millisecond}, dummyMetrics)
	err = processor.processOneByOne()
	require.NoError(t, err)
	err = processor.processOneByOne()
	require.NoError(t, err)
	err = processor.processOneByOne()
	require.ErrorContains(t, err, "next tick is in the future")
}

func TestProcessor_processOneByOne_epochChange(t *testing.T) {
	client := &TestClient{
		epoch:       42,
		tick:        101,
		InitialTick: 100,
	}
	clientPool := &TestPool{
		client: client,
	}
	testDir := t.TempDir()
	dataPool, err := db.NewDatabasePool(testDir, 5)
	require.NoError(t, err)

	processor := NewProcessor(clientPool, dataPool, &TestValidator{}, Config{ProcessTickTimeout: time.Millisecond}, dummyMetrics)
	err = processor.processOneByOne()
	require.NoError(t, err)
	err = processor.processOneByOne()
	require.NoError(t, err)
	err = processor.processOneByOne()
	require.ErrorContains(t, err, "next tick is in the future")

	// new epoch
	client.epoch = 43
	client.tick = 202
	client.InitialTick = 200

	err = processor.processOneByOne()
	require.NoError(t, err)
	err = processor.processOneByOne()
	require.NoError(t, err)
	err = processor.processOneByOne()
	require.NoError(t, err)
	err = processor.processOneByOne()
	require.ErrorContains(t, err, "next tick is in the future")

	_, err = dataPool.GetDbForEpoch(42) // old epoch
	require.NoError(t, err)
	_, err = dataPool.GetDbForEpoch(43) // new epoch
	require.NoError(t, err)
}

// During an epoch change some nodes still report the old epoch. With only one open epoch the
// old database is already closed then. The answer must be skipped without a crash.
func TestProcessor_processOneByOne_staleNodeAfterEpochChange(t *testing.T) {
	client := &TestClient{epoch: 42, tick: 101, InitialTick: 100}
	pool := &TrackingPool{client: client}
	dataPool, err := db.NewDatabasePool(t.TempDir(), 1)
	require.NoError(t, err)
	defer dataPool.Close()
	proc := NewProcessor(pool, dataPool, TestValidator{}, Config{ProcessTickTimeout: time.Second}, dummyMetrics)
	require.NoError(t, proc.processOneByOne())

	// epoch change
	client.epoch, client.tick, client.InitialTick = 43, 1002, 1000
	require.NoError(t, proc.processOneByOne())
	require.Equal(t, uint32(1000), lastProcessedTick(t, dataPool, 43))

	// a node that has not switched yet
	client.epoch, client.tick, client.InitialTick = 42, 101, 100
	closedBefore := pool.closeCalled
	require.ErrorIs(t, proc.processOneByOne(), db.ErrEpochTooOld)
	require.Equal(t, closedBefore+1, pool.closeCalled, "connection to the stale node must be closed")
	require.Equal(t, uint16(43), proc.GetTickStatus().LiveEpoch, "stale node must not change the live status")
	require.Equal(t, uint32(1002), proc.GetTickStatus().LiveTick)

	// processing continues with the next up to date node
	client.epoch, client.tick, client.InitialTick = 43, 1002, 1000
	require.NoError(t, proc.processOneByOne())
	require.Equal(t, uint32(1001), lastProcessedTick(t, dataPool, 43))
}

// The live status must keep moving if a new database cannot be opened. Otherwise the health
// endpoint would keep reporting up to date while processing is stuck.
func TestProcessor_processOneByOne_liveStatusUpdatedWhenOpeningDatabaseFails(t *testing.T) {
	client := &TestClient{epoch: 42, tick: 101, InitialTick: 100}
	dir := t.TempDir()
	dataPool, err := db.NewDatabasePool(dir, 1)
	require.NoError(t, err)
	defer dataPool.Close()
	proc := NewProcessor(&TrackingPool{client: client}, dataPool, TestValidator{}, Config{ProcessTickTimeout: time.Second}, dummyMetrics)
	require.NoError(t, proc.processOneByOne())

	// a file in place of the database directory
	require.NoError(t, os.WriteFile(filepath.Join(dir, "43"), nil, 0600))
	client.epoch, client.tick, client.InitialTick = 43, 1002, 1000
	err = proc.processOneByOne()
	require.Error(t, err)
	require.NotErrorIs(t, err, db.ErrEpochTooOld)
	require.Equal(t, uint16(43), proc.GetTickStatus().LiveEpoch)
	require.Equal(t, uint32(1002), proc.GetTickStatus().LiveTick)
}

func lastProcessedTick(t *testing.T, dataPool *db.DatabasePool, epoch uint16) uint32 {
	t.Helper()
	store, err := dataPool.GetDbForEpoch(epoch)
	require.NoError(t, err)
	tick, err := store.GetLastProcessedTick(t.Context())
	require.NoError(t, err)
	return tick.TickNumber
}

func TestProcessor_processOneByOne_clientClosedWhenNextTickInFuture(t *testing.T) {
	// InitialTick > tick forces nextTick=100 > tick=99 on the first call.
	client := &TestClient{
		epoch:       42,
		tick:        99,
		InitialTick: 100,
	}
	pool := &TrackingPool{client: client}
	testDir := t.TempDir()
	dataPool, err := db.NewDatabasePool(testDir, 5)
	require.NoError(t, err)

	processor := NewProcessor(pool, dataPool, &TestValidator{}, Config{ProcessTickTimeout: time.Second}, dummyMetrics)
	err = processor.processOneByOne()
	require.ErrorContains(t, err, "next tick is in the future")

	// this errors before reaching validation, so only the primary connection is acquired
	require.Equal(t, 1, pool.closeCalled, "the primary client should be closed on error")
	require.Equal(t, 0, pool.putCalled, "no clients should be returned to pool on error")
}

func TestProcessor_processOneByOne_clientClosedWhenTickNotReady(t *testing.T) {
	// nextTick == tick but not enough aligned votes.
	client := &TestClient{
		epoch:        42,
		tick:         100,
		InitialTick:  100,
		alignedVotes: 450,
	}
	pool := &TrackingPool{client: client}
	testDir := t.TempDir()
	dataPool, err := db.NewDatabasePool(testDir, 5)
	require.NoError(t, err)

	processor := NewProcessor(pool, dataPool, &TestValidator{}, Config{ProcessTickTimeout: time.Second}, dummyMetrics)
	err = processor.processOneByOne()
	require.ErrorContains(t, err, "tick not ready")

	// this errors before reaching validation, so only the primary connection is acquired
	require.Equal(t, 1, pool.closeCalled, "the primary client should be closed on error")
	require.Equal(t, 0, pool.putCalled, "no clients should be returned to pool on error")
}

func TestProcessor_processOneByOne_clientClosedOnError(t *testing.T) {
	client := &TestClient{
		epoch:       42,
		tick:        101,
		InitialTick: 100,
	}
	pool := &TrackingPool{client: client}
	testDir := t.TempDir()
	dataPool, err := db.NewDatabasePool(testDir, 5)
	require.NoError(t, err)

	processor := NewProcessor(pool, dataPool, FailingValidator{}, Config{ProcessTickTimeout: time.Second}, dummyMetrics)
	err = processor.processOneByOne()
	require.Error(t, err)

	require.Equal(t, 2, pool.closeCalled, "both clients should be closed on error")
	require.Equal(t, 0, pool.putCalled, "no clients should be returned to pool on error")
}
