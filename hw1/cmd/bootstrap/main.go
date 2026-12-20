package main

import (
	"crypto/rand"
	"ddia/hw1/internal/grafanaapi"
	"encoding/hex"
	"errors"
	"fmt"
	"log"
	"os"
	"time"
)

func secret() error {
	const path = "/run/admin/password"
	if _, err := os.Stat(path); err == nil {
		return nil
	} else if !errors.Is(err, os.ErrNotExist) {
		return err
	}
	b := make([]byte, 32)
	if _, err := rand.Read(b); err != nil {
		return err
	}
	return writePrivate(path, hex.EncodeToString(b), 472)
}

func writePrivate(path, value string, uid int) error {
	tmp := path + ".tmp"
	if err := os.WriteFile(tmp, []byte(value), 0600); err != nil {
		return err
	}
	if err := os.Chown(tmp, uid, uid); err != nil {
		return err
	}
	return os.Rename(tmp, path)
}

func token() error {
	b, err := os.ReadFile("/run/admin/password")
	if err != nil {
		return err
	}
	client := grafanaapi.Client{URL: "http://grafana:3000", AdminPassword: string(b)}
	const name = "notes-dashboard-generator"
	type account struct {
		ID   int
		Name string
	}
	var list struct{ ServiceAccounts []account }
	if err := client.Call("GET", "serviceaccounts/search?query="+name, nil, &list); err != nil {
		return err
	}
	var a account
	for _, item := range list.ServiceAccounts {
		if item.Name == name {
			a = item
			break
		}
	}
	if a.ID == 0 {
		if err := client.Call("POST", "serviceaccounts", map[string]string{"name": name, "role": "Editor"}, &a); err != nil {
			return err
		}
	}
	var result struct{ Key string }
	if err := client.Call("POST", fmt.Sprintf("serviceaccounts/%d/tokens", a.ID), map[string]any{
		"name": fmt.Sprintf("compose-%d", time.Now().UnixNano()), "secondsToLive": 600,
	}, &result); err != nil {
		return err
	}
	if result.Key == "" {
		return errors.New("empty token")
	}
	return writePrivate("/run/generator/token", result.Key, 10001)
}

func main() {
	const usage = "usage: bootstrap secret|token"
	if len(os.Args) != 2 {
		log.Fatal(usage)
	}
	var err error
	switch os.Args[1] {
	case "secret":
		err = secret()
	case "token":
		err = token()
	default:
		log.Fatal(usage)
	}
	if err != nil {
		log.Fatal(err)
	}
}
