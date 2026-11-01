// Carries a session ID through every call without passing it around.
//
// Run:
//
//	go run ./example/06-sessions
//
// Needs: nothing but Go.
package main

import (
	"context"
	"fmt"
	"log"
	"time"

	pepper "github.com/agberohq/pepper"
)

type text struct {
	Text string `json:"text" msgpack:"text"`
}

func main() {
	pp, err := pepper.New()
	if err != nil {
		log.Fatalf("new: %v", err)
	}
	defer func() { _ = pp.Stop() }()

	// Register before Start(): capabilities added after boot never reach a
	// worker, so calls to them are not routed.
	err = pp.Register(pepper.Func("session.echo",
		func(ctx context.Context, in text) (text, error) {
			// Available in every Go Func; empty when the call had no session.
			return text{Text: "session=" + pepper.SessionFromContext(ctx)}, nil
		},
	))
	if err != nil {
		log.Fatalf("register: %v", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	if err := pp.Start(ctx); err != nil {
		log.Fatalf("start: %v", err)
	}

	// The ID is yours to persist — a cookie, a JWT claim, a header.
	sess := pp.NewSession()
	fmt.Printf("new session: %s\n", sess.ID())
	if err := sess.Set("preference", "concise"); err != nil {
		log.Fatalf("set: %v", err)
	}

	out, err := pepper.Call[text]{
		Cap:   "session.echo",
		Input: text{},
	}.Session(sess).Do(ctx)
	if err != nil {
		log.Fatalf("call: %v", err)
	}
	fmt.Printf("capability saw %s\n", out.Text)

	// On the next request, resume from the ID and the values are still there.
	resumed := pp.Session(sess.ID())
	if v, ok := resumed.Get("preference"); ok {
		fmt.Printf("resumed preference: %v\n", v)
	}
}
