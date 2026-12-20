package main

import (
	"flag"
	"io"
	"log"
	"math/rand/v2"
	"net/http"
	"strings"
	"time"
)

func send(client *http.Client, host string) {
	method := []string{"GET", "POST", "PUT"}[rand.IntN(3)]
	path, body := "/notes/latest", ""
	bad := rand.IntN(100) < 12
	if method == "GET" {
		if bad {
			path = "/notes/missing"
		}
	} else {
		if method == "POST" {
			path = "/notes"
		}
		if !bad {
			body = "hello"
		}
	}
	req, err := http.NewRequest(method, host+path, strings.NewReader(body))
	if err != nil {
		log.Print(err)
		return
	}
	res, err := client.Do(req)
	if err != nil {
		log.Print(err)
		return
	}
	defer res.Body.Close()
	io.Copy(io.Discard, res.Body)
	if res.StatusCode >= 500 {
		log.Print(res.Status)
	}
}

func targetRPS(elapsed time.Duration) float64 {
	const floor, peak = 2.0, 15.0
	const warmup, ramp, hold = 45 * time.Second, 90 * time.Second, 45 * time.Second
	phase := elapsed % (warmup + ramp + hold)
	if phase < warmup {
		return floor
	}
	progress := min(1.0, float64(phase-warmup)/float64(ramp))
	return floor + (peak-floor)*progress
}

func main() {
	targets := flag.String("targets", "http://api-1:8080,http://api-2:8080", "comma-separated app URLs")
	flag.Parse()
	hosts := strings.Split(*targets, ",")
	client := &http.Client{Timeout: 2 * time.Second}
	active := make(chan struct{}, 10)
	start := time.Now()
	for {
		active <- struct{}{}
		go func() {
			defer func() { <-active }()
			send(client, hosts[rand.IntN(len(hosts))])
		}()
		rps := targetRPS(time.Since(start))
		time.Sleep(time.Duration(float64(time.Second) / rps))
	}
}
