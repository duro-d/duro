// Open-loop driver for the public Duro API. One record per scheduled operation.
package main

import (
	"bytes"
	"compress/gzip"
	"encoding/csv"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"math/rand"
	"net/http"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"
)

type driver struct {
	url, scenario, prefix                          string
	client                                         http.Client
	iterations, active, rate, seconds, seed, limit int
}

type outcome struct {
	Code       string
	KV, Result *struct {
		Remaining *int
		Check     *int32
		Pad       string
	}
}

func (d *driver) send(path string, data []byte) outcome {
	req, err := http.NewRequest("POST", d.url+"/v1/"+path, bytes.NewReader(data))
	if err != nil {
		panic(err)
	}
	req.Header.Set("Authorization", "Bearer "+os.Getenv("DURO_TOKEN"))
	req.Header.Set("Content-Type", "application/json")
	res, err := d.client.Do(req)
	if err != nil {
		if e, ok := err.(interface{ Timeout() bool }); ok && e.Timeout() {
			return outcome{Code: "TIMEOUT"}
		}
		return outcome{Code: "IO"}
	}
	defer res.Body.Close()
	var o outcome
	buf, err := io.ReadAll(io.LimitReader(res.Body, 65537))
	if err != nil || json.Unmarshal(buf, &o) != nil {
		return outcome{Code: "INVALID"}
	}
	if res.StatusCode == 200 {
		o.Code = "OK"
	} else if o.Code == "" {
		o.Code = "INVALID"
	}
	return o
}

func (d *driver) object(r *rand.Rand, second int) int {
	switch d.scenario {
	case "overload":
		if second >= d.seconds/4 && second < 3*d.seconds/4 && r.Intn(5) != 0 {
			return 0
		}
	case "hot":
		return 0
	case "skew", "rotate":
		n := d.active / 5
		start := 0
		if d.scenario == "rotate" && second >= d.seconds/2 {
			start = n
		}
		if r.Intn(5) != 0 {
			return start + r.Intn(n)
		}
		return (start + n + r.Intn(d.active-n)) % d.active
	}
	return r.Intn(d.active)
}

func (d *driver) payload(id, i int, read bool) (string, []byte) {
	obj := "b" + strconv.Itoa(id)
	if read {
		return "read", []byte(fmt.Sprintf(`{"object_id":%q}`, obj))
	}
	return "invoke", []byte(fmt.Sprintf(`{"object_id":%q,"request_id":%q,"method":"spend","argument":{"iterations":%d,"seed":%d}}`, obj, d.prefix+strconv.Itoa(i), d.iterations, d.seed))
}

func (d *driver) prepare(stored int) {
	jobs := make(chan int)
	var wg sync.WaitGroup
	for range min(stored, 8) {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for id := range jobs {
				buf := []byte(fmt.Sprintf(`{"object_id":"b%d","request_id":"init","type":"bench","version":"1","input":null}`, id))
				for attempts := 0; ; attempts++ {
					o := d.send("create", buf)
					if o.Code == "OK" {
						break
					}
					if attempts >= 20 {
						panic(fmt.Sprintf("create b%d: %s", id, o.Code))
					}
					time.Sleep(250 * time.Millisecond)
				}
			}
		}()
	}
	for i := range stored {
		jobs <- i
		if i > 0 && i%500 == 0 {
			fmt.Fprintln(os.Stderr, "created", i, time.Now())
		}
	}
	close(jobs)
	wg.Wait()
}

func (d *driver) execute(start, due time.Time, i, id int, read bool, check int32) []string {
	path, data := d.payload(id, i, read)
	sent := time.Now()
	var codes []string
	balance := -1
	invalid := false
	accept := func(o outcome) {
		codes = append(codes, o.Code)
		if o.Code != "OK" {
			return
		}
		v := o.Result
		if read {
			v = o.KV
		}
		if v == nil || v.Remaining == nil || (!read && (v.Check == nil || *v.Check != check)) || (read && v.Pad != strings.Repeat("x", 1000)) || (balance != -1 && balance != *v.Remaining) || *v.Remaining < 0 {
			invalid = true
			return
		}
		balance = *v.Remaining
	}
	if !read && d.scenario == "duplicate" {
		other := make(chan outcome, 1)
		go func() { other <- d.send(path, data) }()
		accept(d.send(path, data))
		accept(<-other)
	} else {
		accept(d.send(path, data))
	}
	if balance < 0 && !invalid && codes[0] != "DOMAIN_REJECTED" && codes[0] != "OVERLOADED" {
		time.Sleep(40 * time.Millisecond)
		accept(d.send(path, data))
	}
	if invalid {
		codes = append(codes, "INVALID")
	}
	return []string{strconv.Itoa(i), strconv.Itoa(id), path, strconv.FormatInt(due.Sub(start).Microseconds(), 10), strconv.FormatInt(sent.Sub(start).Microseconds(), 10), strconv.FormatInt(time.Since(start).Microseconds(), 10), strings.Join(codes, "+"), strconv.Itoa(balance)}
}

func (d *driver) run(w *csv.Writer) {
	r := rand.New(rand.NewSource(int64(d.seed)))
	check := int32(d.seed)
	for i := range d.iterations {
		check = (check^int32(i))*1664525 + 1013904223
	}
	sem := make(chan struct{}, d.limit)
	records := make(chan []string, d.limit)
	done := make(chan struct{})
	go func() {
		defer close(done)
		for row := range records {
			if err := w.Write(row); err != nil {
				panic(err)
			}
		}
	}()
	var wg sync.WaitGroup
	start := time.Now()
	fmt.Println(start.UnixMicro())
	i := 0
	for s := range d.seconds {
		rate := d.rate
		if d.scenario == "overload" && s >= d.seconds/4 && s < 3*d.seconds/4 {
			rate *= 10
		}
		for j := range rate {
			due := start.Add(time.Duration(s)*time.Second + time.Duration(j)*time.Second/time.Duration(rate))
			id := d.object(r, s)
			// At NFR scale random sampling alone can miss the transferred
			// object for the entire recovery interval. Include one probe per
			// second in the offered stream, keeping the 80/20 split.
			if (d.scenario == "move" || d.scenario == "failure") && d.active >= 1000 && j == 0 {
				id = 0
			}
			seq := i
			i++
			read := seq%5 == 4
			time.Sleep(time.Until(due))
			if time.Since(due) < 50*time.Millisecond {
				select {
				case sem <- struct{}{}:
					wg.Add(1)
					go func() {
						defer wg.Done()
						records <- d.execute(start, due, seq, id, read, check)
						<-sem
					}()
					continue
				default:
				}
			}
			path, _ := d.payload(id, seq, read)
			records <- []string{strconv.Itoa(seq), strconv.Itoa(id), path, strconv.FormatInt(due.Sub(start).Microseconds(), 10), "-1", "-1", "MISSED", "-1"}
		}
	}
	time.Sleep(time.Until(start.Add(time.Duration(d.seconds) * time.Second)))
	wg.Wait()
	close(records)
	<-done
}

func main() {
	d := driver{}
	flag.StringVar(&d.url, "url", "", "loopback gateway")
	flag.StringVar(&d.prefix, "prefix", "r", "operation ID prefix")
	flag.StringVar(&d.scenario, "scenario", "uniform", "traffic pattern")
	flag.IntVar(&d.rate, "rate", 50, "arrivals per second")
	flag.IntVar(&d.seconds, "seconds", 5, "admission seconds")
	flag.IntVar(&d.active, "active", 50, "active set")
	flag.IntVar(&d.iterations, "iterations", 0, "JS work")
	flag.IntVar(&d.limit, "limit", 128, "max pending logical operations")
	flag.IntVar(&d.seed, "seed", 19, "seed")
	stored := flag.Int("prepare", 0, "create objects only")
	out := flag.String("out", "", "gzip CSV")
	flag.Parse()
	if d.active < 5 || d.limit < 1 || d.rate < 1 || d.seconds < 1 || !strings.HasPrefix(d.url, "http://127.0.0.1:") || os.Getenv("DURO_TOKEN") == "" {
		panic("invalid settings")
	}
	d.client = http.Client{Timeout: 5 * time.Second, Transport: &http.Transport{MaxIdleConnsPerHost: d.limit * 2, MaxConnsPerHost: d.limit * 2}}
	if *stored > 0 {
		d.prepare(*stored)
		return
	}
	file, err := os.Create(*out)
	if err != nil {
		panic(err)
	}
	z := gzip.NewWriter(file)
	w := csv.NewWriter(z)
	d.run(w)
	w.Flush()
	for _, err := range []error{w.Error(), z.Close(), file.Close()} {
		if err != nil {
			panic(err)
		}
	}
}
