package ringpop

import (
	"fmt"
	"math/rand/v2"
	"slices"
	"strconv"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/temporalio/ringpop-go/hashring"
	rpmembership "github.com/temporalio/ringpop-go/membership"
	"go.temporal.io/server/common/primitives"
	"go.temporal.io/server/common/util"
)

// TestBuildShardTableBalanced checks that every host owns floor or ceil of numShards/hosts shards.
func TestBuildShardTableBalanced(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct{ hosts, shards int }{
		{1, 16}, {3, 4}, {3, 512}, {7, 1024}, {40, 4096}, {340, 16384}, {20, 10},
	} {
		t.Run(fmt.Sprintf("%d-hosts-%d-shards", tc.hosts, tc.shards), func(t *testing.T) {
			t.Parallel()
			hosts := randomHostAddrs(rand.New(rand.NewPCG(uint64(tc.hosts), uint64(tc.shards))), tc.hosts)
			table := buildShardTable(testRing(hosts), tc.shards)
			require.Len(t, table, tc.shards)

			counts := shardCounts(table)
			lo, hi := tc.shards/tc.hosts, (tc.shards+tc.hosts-1)/tc.hosts
			for _, h := range hosts {
				require.GreaterOrEqual(t, counts[h], lo, h)
				require.LessOrEqual(t, counts[h], hi, h)
			}
		})
	}
}

// TestBuildShardTableIgnoresMemberOrder checks that the table depends only on the set of members.
func TestBuildShardTableIgnoresMemberOrder(t *testing.T) {
	t.Parallel()
	rng := rand.New(rand.NewPCG(1, 2))
	hosts := randomHostAddrs(rng, 50)
	want := buildShardTable(testRing(hosts), 4096)
	for range 3 {
		shuffled := slices.Clone(hosts)
		rng.Shuffle(len(shuffled), func(i, j int) { shuffled[i], shuffled[j] = shuffled[j], shuffled[i] })
		require.Equal(t, want, buildShardTable(testRing(shuffled), 4096))
	}
}

// TestBuildShardTableMovesOnlyExcess checks that switching from the ring to the table moves no more shards
// than the ring puts above the per-host floor.
func TestBuildShardTableMovesOnlyExcess(t *testing.T) {
	t.Parallel()
	hosts := randomHostAddrs(rand.New(rand.NewPCG(3, 4)), 100)
	const numShards = 8192
	ring := testRing(hosts)
	ringOwners := make([]string, numShards)
	for i := range ringOwners {
		ringOwners[i], _ = ring.Lookup(strconv.Itoa(i + 1))
	}
	limit := 0
	for _, c := range shardCounts(ringOwners) {
		limit += max(0, c-numShards/len(hosts))
	}

	table := buildShardTable(ring, numShards)
	moved := 0
	for i := range table {
		if table[i] != ringOwners[i] {
			moved++
		}
	}
	require.LessOrEqual(t, moved, limit)
}

// TestBuildShardTableEmpty checks that there's no table without hosts or shards.
func TestBuildShardTableEmpty(t *testing.T) {
	t.Parallel()
	require.Nil(t, buildShardTable(testRing(nil), 16))
	require.Nil(t, buildShardTable(testRing([]string{"10.0.0.1:7234"}), 0))
}

// TestBalancedShardCount checks that the shard count is used only when every host advertises the same one.
func TestBalancedShardCount(t *testing.T) {
	t.Parallel()
	host := func(v string) *hostInfo {
		if v == "" {
			return newHostInfo("h", nil)
		}
		return newHostInfo("h", map[string]string{balancedShardsKey: v})
	}
	for _, tc := range []struct {
		name   string
		labels []string
		want   int
	}{
		{"none", nil, 0},
		{"all", []string{"512", "512", "512"}, 512},
		{"one missing", []string{"512", "", "512"}, 0},
		{"disagree", []string{"512", "1024"}, 0},
		{"not a number", []string{"many"}, 0},
		{"zero", []string{"0"}, 0},
		{"too big", []string{strconv.Itoa(maxBalancedShards + 1)}, 0},
	} {
		hosts := util.MapSlice(tc.labels, host)
		require.Equal(t, tc.want, balancedShardCount(hosts), tc.name)
	}
}

// TestLookupUsesShardTable checks that shard keys resolve through the table and other keys through the ring.
func TestLookupUsesShardTable(t *testing.T) {
	t.Parallel()
	hosts := gradualTestHosts(10)
	r := gradualTestResolver(hosts, time.Now())
	rh := r.loadRingAndHosts()
	rh.shards = buildShardTable(rh.ring, 64)
	r.ringAndHosts.Store(rh)

	for i, want := range rh.shards {
		key := strconv.Itoa(i + 1)
		addrs, _ := r.lookupN(key, 3, time.Now())
		require.Len(t, addrs, 3)
		require.Equal(t, want, addrs[0], key)
		require.NotContains(t, addrs[1:], want, key)
		require.Equal(t, want, lookupOne(t, r, key, time.Now()))
	}
	for _, key := range []string{"0", "65", "01", "some-key"} {
		want, _ := rh.ring.Lookup(key)
		require.Equal(t, want, lookupOne(t, r, key, time.Now()), key)
	}
}

// TestLookupShardTableOwnerLeaving checks that a shard whose table owner has passed its stop time
// resolves through the ring without that owner.
func TestLookupShardTableOwnerLeaving(t *testing.T) {
	t.Parallel()
	now := time.Now()
	hosts := gradualTestHosts(5)
	r := gradualTestResolver(hosts, now)
	rh := r.loadRingAndHosts()
	rh.shards = buildShardTable(rh.ring, 64)
	leaving := rh.shards[0]
	rh.presence = map[string]*presence{leaving: {leaveStart: now, leaveEnd: now}}
	r.ringAndHosts.Store(rh)

	got := lookupOne(t, r, "1", now)
	require.NotEqual(t, leaving, got)
}

// TestMonitorBalancedShards checks that a real ringpop cluster switches to the table once every history
// host sets the label, and back to the ring once one host removes it.
func TestMonitorBalancedShards(t *testing.T) {
	t.Parallel()
	const numShards = 64
	service := primitives.HistoryService
	cluster := newTestCluster(t, "balanced-shards", 4, "127.0.0.1", "", service, "127.0.0.1", nil, nil, true)
	require.NotNil(t, cluster)
	t.Cleanup(cluster.Stop)

	resolvers := make([]*serviceResolver, len(cluster.rings))
	for i, m := range cluster.rings {
		res, err := m.GetResolver(service)
		require.NoError(t, err)
		resolvers[i] = res.(*serviceResolver)
	}
	require.Eventually(t, func() bool {
		for _, res := range resolvers {
			_ = res.refresh(refreshModeAlways)
			if res.MemberCount() != len(cluster.rings) {
				return false
			}
		}
		return true
	}, 10*time.Second, 100*time.Millisecond)

	for _, m := range cluster.rings {
		m.balancedShards.numShards = numShards
		m.updateBalancedShardsLabel(true)
	}
	require.Eventually(t, func() bool {
		return allResolversAgree(resolvers, numShards, true)
	}, 10*time.Second, 100*time.Millisecond)

	counts := map[string]int{}
	for shard := 1; shard <= numShards; shard++ {
		host, err := resolvers[0].Lookup(strconv.Itoa(shard))
		require.NoError(t, err)
		counts[host.GetAddress()]++
	}
	require.Len(t, counts, len(cluster.rings))
	for addr, c := range counts {
		require.Equal(t, numShards/len(cluster.rings), c, addr)
	}

	cluster.rings[0].updateBalancedShardsLabel(false)
	require.Eventually(t, func() bool {
		return allResolversAgree(resolvers, numShards, false)
	}, 10*time.Second, 100*time.Millisecond)
}

// allResolversAgree refreshes each resolver and reports whether all of them have (or lack) a shard table and
// resolve every shard to the same host.
func allResolversAgree(resolvers []*serviceResolver, numShards int, balanced bool) bool {
	var first []string
	for _, res := range resolvers {
		_ = res.refresh(refreshModeAlways)
		if (res.loadRingAndHosts().shards != nil) != balanced {
			return false
		}
		owners := make([]string, numShards)
		for i := range owners {
			host, err := res.Lookup(strconv.Itoa(i + 1))
			if err != nil {
				return false
			}
			owners[i] = host.GetAddress()
		}
		if first == nil {
			first = owners
		} else if !slices.Equal(first, owners) {
			return false
		}
	}
	return true
}

func testRing(hosts []string) *hashring.HashRing {
	ring := newHashRing(100)
	ring.AddMembers(util.MapSlice(hosts, func(h string) rpmembership.Member { return newHostInfo(h, nil) })...)
	return ring
}

func randomHostAddrs(rng *rand.Rand, n int) []string {
	seen := map[string]bool{}
	var out []string
	for len(out) < n {
		h := fmt.Sprintf("10.%d.%d.%d:7234", 100+rng.IntN(20), rng.IntN(256), 1+rng.IntN(254))
		if !seen[h] {
			seen[h] = true
			out = append(out, h)
		}
	}
	return out
}

func shardCounts(owners []string) map[string]int {
	counts := map[string]int{}
	for _, h := range owners {
		counts[h]++
	}
	return counts
}
