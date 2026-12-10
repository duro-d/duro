package placement

import (
	"fmt"
	"math/rand/v2"
	"os"
	"strconv"
	"testing"
)

var sizes = []int{1, 2, 3, 4, 5, 10, 15, 25, 50, 100}
var keySeeds = []uint64{41, 101, 421, 809, 2026}
var nodeSeeds = []uint64{291, 619, 977, 1097, 2531}

func scaleWorkers(seed uint64) []Candidate {
	nodes := workers(101)
	rng := rand.New(rand.NewPCG(seed, 97))
	seen := map[string]bool{}
	for i := range nodes {
		id := fmt.Sprintf("w-%016x", rng.Uint64())
		if seen[id] {
			panic("duplicate worker ID")
		}
		nodes[i].ID = id
		seen[id] = true
	}
	return nodes
}

func TestScaleExperiment(t *testing.T) {
	for trial, keySeed := range keySeeds {
		nodes := scaleWorkers(nodeSeeds[trial])
		corpus := keys(keySeed, 100000)
		for _, n := range sizes {
			for _, name := range algorithms {
				before := selector(name, nodes[:n])
				after := selector(name, nodes[:n+1])
				counts := make(map[string]int, n)
				var moved, extra, maxCount int
				for i, key := range corpus {
					old, next := before(key), after(key)
					counts[old]++
					maxCount = max(maxCount, counts[old])
					if old != next {
						moved++
						if next != nodes[n].ID {
							extra++
						}
					}
					switch total := i + 1; total {
					case 1000, 10000, 100000:
						if name != "modulo" && extra != 0 {
							t.Fatal("movement between existing nodes", name, n)
						}
						fmt.Printf("LAB-SCALE %d,%d,%d,%d,%s,%d,%d,%d\n",
							keySeed, nodeSeeds[trial], n, total, name, maxCount, moved, extra)
					}
				}
			}
		}
	}
}

func BenchmarkScaleExperiment(b *testing.B) {
	nodes, corpus := scaleWorkers(nodeSeeds[0]), keys(421, 1<<14)
	rotation, _ := strconv.Atoi(os.Getenv("DURO_LAB_ROTATION"))
	for i := range algorithms {
		name := algorithms[(i+rotation)%len(algorithms)]
		for _, n := range sizes {
			b.Run(fmt.Sprintf("%s/%d", name, n), func(b *testing.B) {
				resolve := selector(name, nodes[:n])
				for _, key := range corpus {
					chosenWorker = resolve(key)
				}
				b.ReportAllocs()
				i := 0
				for b.Loop() {
					chosenWorker = resolve(corpus[i&(len(corpus)-1)])
					i++
				}
			})
		}
	}
}
