// Copyright 2022 The CubeFS Authors.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or
// implied. See the License for the specific language governing
// permissions and limitations under the License.

package stream

import (
	"bytes"
	"crypto/rand"
	"errors"
	"hash/crc32"
	"sync"
	"testing"

	"github.com/golang/mock/gomock"
	"github.com/stretchr/testify/require"

	"github.com/cubefs/cubefs/blobstore/api/access"
	"github.com/cubefs/cubefs/blobstore/common/codemode"
	"github.com/cubefs/cubefs/blobstore/common/ec"
	"github.com/cubefs/cubefs/blobstore/common/proto"
)

func TestAccessStreamPutAtBase(t *testing.T) {
	ctx := ctxWithName("TestAccessStreamPutAtBase")
	sumChecker := func(size int, data []byte) {
		dataShards.clean()

		hasherMap := access.HasherMap{
			access.HashAlgCRC32: access.HashAlgCRC32.ToHasher(),
		}
		hashSumMap := make(access.HashSumMap, len(hasherMap))
		err := streamer.PutAt(ctx(), bytes.NewReader(data), clusterID, 1, 10000, int64(size), hasherMap)
		require.Nil(t, err)
		for alg, hasher := range hasherMap {
			hashSumMap[alg] = hasher.Sum(nil)
		}
		require.Equal(t, hashSumMap.GetSumVal(access.HashAlgCRC32), crc32.ChecksumIEEE(data[:size]))
	}
	// 0
	{
		size := 0
		err := streamer.PutAt(ctx(), newReader(size), clusterID, 1, 10000, int64(size), nil)
		require.NotNil(t, err)
	}
	// 1 byte
	{
		size := 1
		data := make([]byte, size)
		rand.Read(data)
		sumChecker(size, data)

		shardSize := getBufSizes(len(data)).ShardSize
		zeroShard := make([]byte, shardSize)
		shard1 := make([]byte, shardSize)
		copy(shard1, data)

		require.Equal(t, shard1, dataShards.get(1001, 10000))
		require.Equal(t, zeroShard, dataShards.get(1002, 10000))
		require.Equal(t, zeroShard, dataShards.get(1004, 10000))
		require.Equal(t, 0, len(dataShards.get(1005, 10000)))
		require.NotEqual(t, ([]byte)(nil), dataShards.get(1007, 10000))
	}
	// 4M per shard
	{
		size := (1 << 22) * 6
		data := make([]byte, size)
		rand.Read(data)
		sumChecker(size, data)

		require.Equal(t, 1<<22, len(dataShards.get(1001, 10000)))
	}
	// 4M + 1B, put 1B
	{
		size := (1 << 22) + 1
		data := make([]byte, size)
		rand.Read(data)
		sumChecker(1, data)

		shardSize := getBufSizes(1).ShardSize
		require.Equal(t, shardSize, len(dataShards.get(1001, 10000)))
	}
	// 4M, error
	{
		dataShards.clean()
		size := 1 << 22
		err := streamer.PutAt(ctx(), newReader(size), clusterID, 1, 10000, int64(size)+1, nil)
		require.NotNil(t, err)
		require.Equal(t, 0, len(dataShards.get(1001, 10000)))
	}

	dataShards.clean()
}

func TestAccessStreamPutAtEnsureEncoder(t *testing.T) {
	ctx := ctxWithName("TestAccessStreamPutAtEnsureEncoder")
	data := make([]byte, 1<<10)
	rand.Read(data)

	newHandler := func(c *MockClusterController) *Handler {
		return &Handler{
			memPool:           memPool,
			clusterController: c,
			blobnodeClient:    newMockStorageAPI(),
			proxyClient:       proxyClient,
			StreamConfig:      streamer.StreamConfig,
			discardVidChan:    make(chan discardVid, 8),
			stopCh:            make(chan struct{}),
		}
	}

	t.Run("ensure encoder failed", func(t *testing.T) {
		ctr := gomock.NewController(t)
		defer ctr.Finish()

		errMock := errors.New("ensure encoder failed")
		c := NewMockClusterController(ctr)
		c.EXPECT().GetVolumeGetter(clusterID).AnyTimes().Return(volumeGetter, nil)
		c.EXPECT().EnsureEncoder(gomock.Any(), clusterID, codemode.EC6P6).Return(errMock)

		dataShards.clean()
		err := newHandler(c).PutAt(ctx(), bytes.NewReader(data), clusterID, volumeID, 30000, int64(len(data)), nil)
		require.Equal(t, errMock, err)
		// no GetEncoder is expected, gomock fails on unexpected call;
		// and no shard should be written
		require.Equal(t, 0, len(dataShards.get(1001, 30000)))
	})

	t.Run("ensure encoder ok then putat", func(t *testing.T) {
		ctr := gomock.NewController(t)
		defer ctr.Finish()

		c := NewMockClusterController(ctr)
		c.EXPECT().GetVolumeGetter(clusterID).AnyTimes().Return(volumeGetter, nil)
		c.EXPECT().GetServiceController(clusterID).AnyTimes().Return(serviceController, nil)
		ensure := c.EXPECT().EnsureEncoder(gomock.Any(), clusterID, codemode.EC6P6).Return(nil)
		enc, err := ec.NewEncoder(ec.Config{CodeMode: codemode.EC6P6.Tactic()})
		require.NoError(t, err)
		// GetEncoder must be called after EnsureEncoder success
		c.EXPECT().GetEncoder(codemode.EC6P6).After(ensure).Return(enc)

		dataShards.clean()
		err = newHandler(c).PutAt(ctx(), bytes.NewReader(data), clusterID, volumeID, 30000, int64(len(data)), nil)
		require.NoError(t, err)
		require.Equal(t, getBufSizes(len(data)).ShardSize, len(dataShards.get(1001, 30000)))
		dataShards.clean()
	})

	t.Run("concurrent putat", func(t *testing.T) {
		ctr := gomock.NewController(t)
		defer ctr.Finish()

		c := NewMockClusterController(ctr)
		c.EXPECT().GetVolumeGetter(clusterID).AnyTimes().Return(volumeGetter, nil)
		c.EXPECT().GetServiceController(clusterID).AnyTimes().Return(serviceController, nil)
		// racing PutAt requests may call EnsureEncoder concurrently
		c.EXPECT().EnsureEncoder(gomock.Any(), clusterID, codemode.EC6P6).AnyTimes().Return(nil)
		enc, err := ec.NewEncoder(ec.Config{CodeMode: codemode.EC6P6.Tactic()})
		require.NoError(t, err)
		c.EXPECT().GetEncoder(codemode.EC6P6).AnyTimes().Return(enc)

		dataShards.clean()
		h := newHandler(c)
		const workers = 8
		var wg sync.WaitGroup
		wg.Add(workers)
		for i := 0; i < workers; i++ {
			bid := proto.BlobID(40000 + i)
			go func() {
				defer wg.Done()
				_ = h.PutAt(ctx(), bytes.NewReader(data), clusterID, volumeID, bid, int64(len(data)), nil)
			}()
		}
		wg.Wait()
		// all workers share the first data shard vuid, but distinct bids
		for i := 0; i < workers; i++ {
			require.NotEqual(t, 0, len(dataShards.get(1001, proto.BlobID(40000+i))))
		}
		dataShards.clean()
	})
}
