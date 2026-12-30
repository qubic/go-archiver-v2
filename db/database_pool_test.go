package db

import (
	"fmt"
	"os"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestDatabasePool_NewDatabasePool_GivenEmptyDir_DoNotFail(t *testing.T) {
	testDir := t.TempDir()
	databases, err := NewDatabasePool(testDir, 5)
	require.NoError(t, err)
	assert.Len(t, databases.stores, 0)
}

func TestDatabasePool_loadFromDisk_GivenNewDir_CreateIt(t *testing.T) {
	testDir := fmt.Sprintf("%s/%s", t.TempDir(), "foo")
	databases, err := loadFromDisk(testDir, 5)
	require.NoError(t, err)
	assert.Len(t, databases, 0)
	require.DirExists(t, testDir)
}

func TestDatabasePool_loadFromDisk_GivenEmpty_DoNotFail(t *testing.T) {
	testDir := t.TempDir()
	databases, err := loadFromDisk(testDir, 5)
	require.NoError(t, err)
	assert.Len(t, databases, 0)
}

func TestDatabasePool_loadFromDisk_GivenDatabases_LoadDatabases(t *testing.T) {
	testDir := t.TempDir()
	err := os.Mkdir(fmt.Sprintf("%s/%s", testDir, "4711"), 0755)
	require.NoError(t, err)
	err = os.Mkdir(fmt.Sprintf("%s/%s", testDir, "42"), 0755)
	require.NoError(t, err)
	err = os.Mkdir(fmt.Sprintf("%s/%s", testDir, "65535"), 0755)
	require.NoError(t, err)
	err = os.Mkdir(fmt.Sprintf("%s/%s", testDir, "0815"), 0755) // will be ignored (starting with zero)
	require.NoError(t, err)
	err = os.Mkdir(fmt.Sprintf("%s/%s", testDir, "47110815"), 0755) // will be ignored (number too big)
	require.NoError(t, err)
	err = os.Mkdir(fmt.Sprintf("%s/%s", testDir, "1"), 0755) // will be ignored because it's older than 3rd db
	require.NoError(t, err)
	err = os.Mkdir(fmt.Sprintf("%s/%s", testDir, "10"), 0755) // will be ignored because it's older than 3rd db
	require.NoError(t, err)

	databases, err := loadFromDisk(testDir, 3) // max 3
	require.NoError(t, err)
	assert.Len(t, databases, 3)
	assert.Contains(t, databases, uint16(42))
	assert.Contains(t, databases, uint16(4711))
	assert.Contains(t, databases, uint16(65535))
	assert.NotContainsf(t, databases, uint16(815), "0815 should be ignored (starting with zero)")
	assert.NotContainsf(t, databases, uint16(1), "1 is the oldest db and should not have been loaded")
	assert.NotContainsf(t, databases, uint16(10), "10 is older than the 3rd db and should not have been loaded")
}

func TestDatabasePool_GetAvailableEpochs(t *testing.T) {
	testDir := t.TempDir()
	err := os.Mkdir(fmt.Sprintf("%s/%s", testDir, "42"), 0755)
	require.NoError(t, err)
	err = os.Mkdir(fmt.Sprintf("%s/%s", testDir, "43"), 0755)
	require.NoError(t, err)
	err = os.Mkdir(fmt.Sprintf("%s/%s", testDir, "45"), 0755)
	require.NoError(t, err)
	databases, err := NewDatabasePool(testDir, 5)
	require.NoError(t, err)

	epochs := databases.GetAvailableEpochsDescending()
	require.Len(t, epochs, 3)
	require.Equal(t, 45, int(epochs[0]))
	require.Equal(t, 43, int(epochs[1]))
	require.Equal(t, 42, int(epochs[2]))
}

func TestDatabasePool_GetDbForEpoch_ReturnsDbForEpoch(t *testing.T) {
	testDir := t.TempDir()
	err := os.Mkdir(fmt.Sprintf("%s/%s", testDir, "1"), 0755)
	require.NoError(t, err)

	dbPool, err := NewDatabasePool(testDir, 5)
	require.NoError(t, err)

	db1, err := dbPool.GetDbForEpoch(1)
	require.NoError(t, err)
	require.NotNil(t, db1)

	_, err = dbPool.GetDbForEpoch(2)
	require.Error(t, err)
}

func TestDatabasePool_GetOrCreateDbForEpoch_ReturnsDbForEpoch(t *testing.T) {
	testDir := t.TempDir()
	err := os.Mkdir(fmt.Sprintf("%s/%s", testDir, "1"), 0755)
	require.NoError(t, err)

	dbPool, err := NewDatabasePool(testDir, 5)
	require.NoError(t, err)

	require.DirExists(t, fmt.Sprintf("%s/%s", testDir, "1"))
	db1, err := dbPool.GetOrCreateDbForEpoch(1)
	require.NoError(t, err)
	require.NotNil(t, db1)

	require.NoDirExists(t, fmt.Sprintf("%s/%s", testDir, "2"))
	db2, err := dbPool.GetOrCreateDbForEpoch(2)
	require.NoError(t, err)
	require.NotNil(t, db2)
	require.DirExists(t, fmt.Sprintf("%s/%s", testDir, "2")) // created

	require.NotEqual(t, db1, db2)
}

func TestDatabasePool_GivenPurgeEpoch_ThenRemoveKeyFromPool(t *testing.T) {
	testDir := t.TempDir()
	databases, err := NewDatabasePool(testDir, 2)
	require.NoError(t, err)
	assert.Len(t, databases.stores, 0)

	db42, err := databases.GetOrCreateDbForEpoch(42)
	require.NoError(t, err)
	require.NotNil(t, db42)

	db43, err := databases.GetOrCreateDbForEpoch(43)
	require.NoError(t, err)
	require.NotNil(t, db43)

	db42, err = databases.GetDbForEpoch(42)
	require.NoError(t, err)
	require.NotNil(t, db42)

	db44, err := databases.GetOrCreateDbForEpoch(44) // should purge 42
	require.NoError(t, err)
	require.NotNil(t, db44)

	db42, err = databases.GetDbForEpoch(42)
	require.Error(t, err) // 42 is not available anymore
	require.Nil(t, db42)  // 42 is not returned anymore

	// key must not be returned here
	require.NotContains(t, databases.GetAvailableEpochsAscending(), uint16(42))
}

// An epoch older than all open ones would be closed again immediately to keep the limit. The
// pool must refuse it instead of returning a closed store (using one panics).
func TestDatabasePool_GetOrCreateDbForEpoch_GivenPoolFullAndOlderEpoch_ThenError(t *testing.T) {
	for _, maxEpochs := range []int{1, 2} {
		t.Run(fmt.Sprintf("max %d", maxEpochs), func(t *testing.T) {
			testDir := t.TempDir()
			dbPool, err := NewDatabasePool(testDir, maxEpochs)
			require.NoError(t, err)
			defer dbPool.Close()

			open := make([]uint16, 0, maxEpochs)
			for i := range maxEpochs {
				epoch := uint16(43 + i)
				_, err = dbPool.GetOrCreateDbForEpoch(epoch)
				require.NoError(t, err)
				open = append(open, epoch)
			}

			store, err := dbPool.GetOrCreateDbForEpoch(42)
			require.ErrorIs(t, err, ErrEpochTooOld)
			require.Nil(t, store)
			require.NoDirExists(t, fmt.Sprintf("%s/%s", testDir, "42"))

			// the open databases are untouched and usable
			require.Equal(t, open, dbPool.GetAvailableEpochsAscending())
			for _, epoch := range open {
				store, err = dbPool.GetOrCreateDbForEpoch(epoch)
				require.NoError(t, err)
				_, err = store.GetLastProcessedTick(t.Context())
				require.ErrorIs(t, err, ErrNotFound)
			}
		})
	}
}

func TestDatabasePool_GetOrCreateDbForEpoch_GivenFreeSlotAndOlderEpoch_ThenOpen(t *testing.T) {
	dbPool, err := NewDatabasePool(t.TempDir(), 2)
	require.NoError(t, err)
	defer dbPool.Close()

	_, err = dbPool.GetOrCreateDbForEpoch(43)
	require.NoError(t, err)
	store, err := dbPool.GetOrCreateDbForEpoch(42)
	require.NoError(t, err)
	_, err = store.GetLastProcessedTick(t.Context())
	require.ErrorIs(t, err, ErrNotFound)
	require.Equal(t, []uint16{42, 43}, dbPool.GetAvailableEpochsAscending())
}

func TestDatabasePool_GetOrCreateDbForEpoch_GivenPoolFullAndEpochInBetween_ThenCloseOldest(t *testing.T) {
	dbPool, err := NewDatabasePool(t.TempDir(), 2)
	require.NoError(t, err)
	defer dbPool.Close()

	for _, epoch := range []uint16{42, 44} {
		_, err = dbPool.GetOrCreateDbForEpoch(epoch)
		require.NoError(t, err)
	}
	store, err := dbPool.GetOrCreateDbForEpoch(43)
	require.NoError(t, err)
	_, err = store.GetLastProcessedTick(t.Context())
	require.ErrorIs(t, err, ErrNotFound)
	require.Equal(t, []uint16{43, 44}, dbPool.GetAvailableEpochsAscending())
}
