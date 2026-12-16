package ringpop

import (
	"cmp"
	"slices"
	"strconv"

	"github.com/dgryski/go-farm"
	"github.com/temporalio/ringpop-go/hashring"
)

const (
	// balancedShardsKey is set by a history host that opts into balanced shard assignment. The value is the
	// number of history shards. Resolvers use the balanced assignment only when every host in the ring has
	// this label with the same value, so all members agree on both the mode and the set of shard keys.
	balancedShardsKey = "balancedShards"

	// maxBalancedShards bounds the table size a label can ask for.
	maxBalancedShards = 1 << 20
)

// balancedShardCount returns the shard count that every host advertises in balancedShardsKey, or 0 if any
// host doesn't advertise one or the hosts disagree.
func balancedShardCount(hosts []*hostInfo) int {
	if len(hosts) == 0 {
		return 0
	}
	count := 0
	for _, host := range hosts {
		v, ok := host.Label(balancedShardsKey)
		if !ok {
			return 0
		}
		n, err := strconv.Atoi(v)
		if err != nil || n <= 0 || n > maxBalancedShards || (count != 0 && n != count) {
			return 0
		}
		count = n
	}
	return count
}

// buildShardTable returns the owner address of each shard key "1".."numShards", indexed by shard ID minus
// one. Each host owns numShards/len(hosts) shards, and numShards%len(hosts) hosts own one more. The result
// depends only on the ring's members and numShards, so every member that sees the same membership builds
// the same table.
//
// Each shard starts on its ring owner. A host that owns more shards than its quota keeps the ones it ranks
// highest, and the rest move, in shard ID order, to the next host on their ring walk with spare quota. The
// extra slots go to the hosts that own the most shards on the ring, which keeps the number of moved shards
// low.
func buildShardTable(ring *hashring.HashRing, numShards int) []string {
	hosts := ring.Servers()
	if len(hosts) == 0 || numShards <= 0 {
		return nil
	}

	walks := make([][]string, numShards)
	walk := func(shard, i int) string {
		w := walks[shard-1]
		if i >= len(w) {
			w = ring.LookupN(strconv.Itoa(shard), min(len(hosts), max(4, 4*len(w))))
			walks[shard-1] = w
		}
		return w[i]
	}

	natural := make(map[string][]int, len(hosts))
	for shard := 1; shard <= numShards; shard++ {
		owner := walk(shard, 0)
		natural[owner] = append(natural[owner], shard)
	}

	slices.SortFunc(hosts, func(a, b string) int {
		return cmp.Or(
			-cmp.Compare(len(natural[a]), len(natural[b])),
			cmp.Compare(farm.Fingerprint64([]byte(a)), farm.Fingerprint64([]byte(b))),
			cmp.Compare(a, b),
		)
	})
	base, extra := numShards/len(hosts), numShards%len(hosts)

	table := make([]string, numShards)
	spare := make(map[string]int, len(hosts))
	var excess []int
	for i, host := range hosts {
		quota := base
		if i < extra {
			quota++
		}
		shards := natural[host]
		if len(shards) > quota {
			slices.SortFunc(shards, func(a, b int) int {
				return cmp.Or(-cmp.Compare(shardRank(host, a), shardRank(host, b)), cmp.Compare(a, b))
			})
			excess = append(excess, shards[quota:]...)
			shards = shards[:quota]
		}
		for _, shard := range shards {
			table[shard-1] = host
		}
		spare[host] = quota - len(shards)
	}

	slices.Sort(excess)
	for _, shard := range excess {
		// The quotas add up to numShards, so some host on the walk always has room.
		for i := 1; ; i++ {
			host := walk(shard, i)
			if spare[host] > 0 {
				spare[host]--
				table[shard-1] = host
				break
			}
		}
	}
	return table
}

// shardRank orders a host's shards when it has to give some up. It keeps the ones with the highest rank.
func shardRank(host string, shard int) uint64 {
	return farm.Fingerprint64([]byte(host + "#" + strconv.Itoa(shard)))
}

// shardIndex returns the table index for key if key is a shard ID in the table.
func shardIndex(key string, numShards int) (int, bool) {
	id, err := strconv.Atoi(key)
	if err != nil || id < 1 || id > numShards || strconv.Itoa(id) != key {
		return 0, false
	}
	return id - 1, true
}
