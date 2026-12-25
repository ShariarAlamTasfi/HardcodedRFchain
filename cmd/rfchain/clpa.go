package main

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"flag"
	"fmt"
	"math/rand"
	"os"
	"sort"
	"strconv"
	"strings"
)

func addressShardN(address string, shardCount int) (string, error) {
	if shardCount < 2 {
		return "", errors.New("shard count must be at least 2")
	}
	if len(address) != 40 {
		return "", errors.New("address must have 40 hexadecimal digits")
	}
	if _, err := hex.DecodeString(address); err != nil {
		return "", err
	}
	n, err := strconv.ParseUint(address[len(address)-8:], 16, 32)
	if err != nil {
		return "", err
	}
	return fmt.Sprintf("TS%d", n%uint64(shardCount)), nil
}

// clpaPartition implements Community-aware Label Propagation (Li et al., SRDS 2022)
// over the undirected account interaction graph to reduce cross-shard transactions
// while keeping shard transaction workloads balanced.
func clpaPartition(inputs []workloadInput, shardCount, maxIterations int) (map[string]int, error) {
	if shardCount < 2 {
		return nil, errors.New("CLPA requires at least 2 shards")
	}
	if maxIterations <= 0 {
		maxIterations = 20
	}
	adj := map[string]map[string]float64{}
	deg := map[string]float64{}
	assignment := map[string]int{}
	accounts := []string{}
	seen := map[string]bool{}
	addVertex := func(addr string) {
		if seen[addr] {
			return
		}
		seen[addr] = true
		accounts = append(accounts, addr)
		adj[addr] = map[string]float64{}
		n, _ := strconv.ParseUint(addr[len(addr)-8:], 16, 32)
		assignment[addr] = int(n % uint64(shardCount))
	}
	for _, in := range inputs {
		addVertex(in.Sender)
		addVertex(in.Recipient)
		adj[in.Sender][in.Recipient] += 1
		adj[in.Recipient][in.Sender] += 1
		deg[in.Sender] += 1
		deg[in.Recipient] += 1
	}
	sort.Strings(accounts)
	shardLoad := make([]float64, shardCount)
	totalLoad := 0.0
	for _, addr := range accounts {
		s := assignment[addr]
		shardLoad[s] += deg[addr]
		totalLoad += deg[addr]
	}
	if totalLoad == 0 {
		return assignment, nil
	}
	// Balance factor matching BlockEmulator's CLPA penalty term.
	const weightPenalty = 0.5
	for iter := 0; iter < maxIterations; iter++ {
		moved := 0
		for _, addr := range accounts {
			cur := assignment[addr]
			bestShard := cur
			bestScore := -1.0
			edgeTo := make([]float64, shardCount)
			for nb, w := range adj[addr] {
				edgeTo[assignment[nb]] += w
			}
			for s := 0; s < shardCount; s++ {
				if edgeTo[s] == 0 && s != cur {
					continue
				}
				// Load if addr resides in shard s.
				candidateLoad := shardLoad[s]
				if s != cur {
					candidateLoad += deg[addr]
				}
				// Prevent all accounts collapsing into one hot shard.
				if candidateLoad > (totalLoad/float64(shardCount))*1.5 && s != cur {
					continue
				}
				penalty := 1.0 - weightPenalty*(candidateLoad/totalLoad)
				if penalty < 0.01 {
					penalty = 0.01
				}
				score := edgeTo[s] * penalty
				if score > bestScore {
					bestScore = score
					bestShard = s
				}
			}
			if bestShard != cur {
				shardLoad[cur] -= deg[addr]
				shardLoad[bestShard] += deg[addr]
				assignment[addr] = bestShard
				moved++
			}
		}
		if moved == 0 {
			break
		}
	}
	return assignment, nil
}

func applyPartition(inputs []workloadInput, shardCount int, strategy string, saved map[string]string) ([]workloadInput, map[string]string, error) {
	out := make([]workloadInput, len(inputs))
	copy(out, inputs)
	partMap := map[string]string{}
	if strategy == "" {
		strategy = "hash"
	}
	if strategy == "clpa" {
		if len(saved) > 0 {
			for k, v := range saved {
				partMap[k] = v
			}
		} else {
			assigned, err := clpaPartition(out, shardCount, 20)
			if err != nil {
				return nil, nil, err
			}
			for addr, s := range assigned {
				partMap[addr] = fmt.Sprintf("TS%d", s)
			}
		}
		for i := range out {
			src, ok1 := partMap[out[i].Sender]
			dst, ok2 := partMap[out[i].Recipient]
			if !ok1 {
				src, _ = addressShardN(out[i].Sender, shardCount)
				partMap[out[i].Sender] = src
			}
			if !ok2 {
				dst, _ = addressShardN(out[i].Recipient, shardCount)
				partMap[out[i].Recipient] = dst
			}
			out[i].Source = src
			out[i].Destination = dst
		}
		return out, partMap, nil
	}
	if strategy != "hash" {
		return nil, nil, fmt.Errorf("unknown partition strategy %q (use hash or clpa)", strategy)
	}
	for i := range out {
		src, err := addressShardN(out[i].Sender, shardCount)
		if err != nil {
			return nil, nil, err
		}
		dst, err := addressShardN(out[i].Recipient, shardCount)
		if err != nil {
			return nil, nil, err
		}
		out[i].Source = src
		out[i].Destination = dst
		partMap[out[i].Sender] = src
		partMap[out[i].Recipient] = dst
	}
	return out, partMap, nil
}

// generateWorkloadCSV creates a deterministic 9-column BlockEmulator-format CSV
// with realistic hot/community account clusters so both hash and CLPA partitioning
// can be tested immediately on any machine without external downloads.
func generateWorkloadCSV(args []string) error {
	flags := flag.NewFlagSet("gen-workload", flag.ContinueOnError)
	out := flags.String("out", "", "output CSV path")
	count := flags.Int("count", 20, "number of transactions")
	accounts := flags.Int("accounts", 16, "number of distinct user addresses")
	seed := flags.Int64("seed", 42, "deterministic RNG seed")
	crossBias := flags.Int("cross-percent", 70, "approximate community-crossing probability")
	if err := flags.Parse(args); err != nil {
		return err
	}
	if *out == "" || *count < 1 || *count > 10000 || *accounts < 4 || *accounts > 500 || *crossBias < 0 || *crossBias > 100 {
		return errors.New("invalid gen-workload arguments")
	}
	addrs := make([]string, *accounts)
	for i := 0; i < *accounts; i++ {
		sum := sha256.Sum256([]byte(fmt.Sprintf("rfchain-sim-addr-%d-%d", *seed, i)))
		addrs[i] = "0x" + hex.EncodeToString(sum[:20])
	}
	rng := rand.New(rand.NewSource(*seed))
	var b strings.Builder
	for i := 0; i < *count; i++ {
		si := rng.Intn(*accounts)
		// Create two natural interaction communities so CLPA can meaningfully reduce cross-shard edges.
		half := *accounts / 2
		var ri int
		if rng.Intn(100) < *crossBias {
			ri = rng.Intn(*accounts)
		} else if si < half {
			ri = rng.Intn(half)
		} else {
			ri = half + rng.Intn(*accounts-half)
		}
		if ri == si {
			ri = (si + 1) % *accounts
		}
		val := 10 + rng.Intn(990)
		fmt.Fprintf(&b, "%d,,,%s,%s,,0,0,%d\n", i+1, addrs[si], addrs[ri], val)
	}
	if err := os.WriteFile(*out, []byte(b.String()), 0600); err != nil {
		return err
	}
	fmt.Printf("Generated %d transactions across %d accounts -> %s\n", *count, *accounts, *out)
	return nil
}
