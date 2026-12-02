package placement

import (
	"crypto/sha256"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"math/rand/v2"
	"os"
	"slices"
	"sort"
	"strconv"
	"testing"
	"time"
)

const virtualNodes = 128

var algorithms = []string{"hrw", "modulo", "ring128"}

func workers(n int) []Candidate {
	candidates := make([]Candidate, n)
	for i := range candidates {
		candidates[i] = Candidate{ID: fmt.Sprintf("w-%03d", i), Ready: true, Mode: Active, FreeCapacity: 1}
	}
	return candidates
}

func keys(seed uint64, n int) []string {
	rng := rand.New(rand.NewPCG(seed, 43))
	result := make([]string, n)
	for i := range result {
		result[i] = fmt.Sprintf("key-%016x", rng.Uint64())
	}
	return result
}

func hash64(input []byte) uint64 {
	digest := sha256.Sum256(input)
	return binary.BigEndian.Uint64(digest[:8])
}

type lookup func(string) string

func selector(name string, candidates []Candidate) lookup {
	if name == "hrw" {
		return func(key string) string {
			decision, err := Select(HRW, key, candidates, time.Time{})
			if err != nil {
				panic(err)
			}
			return decision.WorkerID
		}
	}
	ids := make([]string, 0, len(candidates))
	for _, c := range candidates {
		if c.canReceive() {
			ids = append(ids, c.ID)
		}
	}
	slices.Sort(ids)
	if len(ids) == 0 {
		panic("empty snapshot")
	}
	if name == "modulo" {
		return func(key string) string {
			if !validID(key) {
				panic("invalid object ID")
			}
			return ids[hash64([]byte(key))%uint64(len(ids))]
		}
	}
	if name != "ring128" {
		panic(name)
	}
	type token struct {
		position uint64
		owner    string
	}
	ring := make([]token, 0, len(ids)*virtualNodes)
	for _, id := range ids {
		for i := range virtualNodes {
			input := binary.BigEndian.AppendUint32(nil, uint32(len(id)))
			input = append(input, id...)
			input = binary.BigEndian.AppendUint32(input, uint32(i))
			ring = append(ring, token{hash64(input), id})
		}
	}
	sort.Slice(ring, func(i, j int) bool {
		if ring[i].position == ring[j].position {
			return ring[i].owner < ring[j].owner
		}
		return ring[i].position < ring[j].position
	})
	return func(key string) string {
		if !validID(key) {
			panic("invalid object ID")
		}
		position := hash64([]byte(key))
		index := sort.Search(len(ring), func(i int) bool { return ring[i].position >= position })
		if index == len(ring) {
			index = 0
		}
		return ring[index].owner
	}
}

type result struct {
	Algorithm                                                                                   string
	Seed                                                                                        uint64
	Objects, AddedRemap, AddedBetweenOld, RemovedRemap, RemovedBetweenSurvivors, ReorderedRemap int
	CountsBeforeAdd, CountsFour, CountsAfterRemove                                              map[string]int
}

func TestAlgorithmComparison(t *testing.T) {
	four := workers(4)
	before := four[:3]
	after := []Candidate{four[0], four[2], four[3]}
	reversed := slices.Clone(four)
	slices.Reverse(reversed)
	for _, seed := range []uint64{41, 101, 421, 809, 2026} {
		corpus := keys(seed, 100000)
		for _, name := range algorithms {
			r := result{Algorithm: name, Seed: seed, Objects: len(corpus), CountsBeforeAdd: map[string]int{},
				CountsFour: map[string]int{}, CountsAfterRemove: map[string]int{}}
			left, center := selector(name, before), selector(name, four)
			right, permuted := selector(name, after), selector(name, reversed)
			for _, key := range corpus {
				a, b, c := left(key), center(key), right(key)
				r.CountsBeforeAdd[a]++
				r.CountsFour[b]++
				r.CountsAfterRemove[c]++
				if a != b {
					r.AddedRemap++
					if b != four[3].ID {
						r.AddedBetweenOld++
					}
				}
				if c != b {
					r.RemovedRemap++
					if b != four[1].ID {
						r.RemovedBetweenSurvivors++
					}
				}
				if permuted(key) != b {
					r.ReorderedRemap++
				}
			}
			if r.ReorderedRemap != 0 || (name != "modulo" && (r.AddedBetweenOld != 0 || r.RemovedBetweenSurvivors != 0)) {
				t.Fatal(r)
			}
			line, err := json.Marshal(r)
			if err != nil {
				t.Fatal(err)
			}
			fmt.Printf("LAB-DATA %s\n", line)
		}
	}
}

var chosenWorker string
var builtSnapshot lookup

func BenchmarkAlgorithmComparison(b *testing.B) {
	corpus := keys(421, 1<<14)
	rotation, _ := strconv.Atoi(os.Getenv("DURO_LAB_ROTATION"))
	for i := range algorithms {
		name := algorithms[(i+rotation)%len(algorithms)]
		for _, n := range []int{4, 64} {
			candidates := workers(n)
			b.Run(fmt.Sprintf("%s/%d/lookup", name, n), func(b *testing.B) {
				resolve := selector(name, candidates)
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
			if name == "hrw" {
				continue
			}
			b.Run(fmt.Sprintf("%s/%d/build", name, n), func(b *testing.B) {
				b.ReportAllocs()
				for b.Loop() {
					builtSnapshot = selector(name, candidates)
				}
			})
		}
	}
}
