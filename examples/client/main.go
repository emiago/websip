package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/emiago/websip"

	"github.com/emiago/sipgo/sip"
)

func main() {
	host := flag.String("host", "localhost:8080", "WebSIP server host and port")
	token := flag.String("token", "demo-token", "demo bearer token")
	flag.Parse()

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	ua, err := websip.NewUA(websip.NewWebSocketDialer(),
		websip.WithIdentity(sip.Uri{Scheme: "sip", User: "alice", Host: *host}))
	if err != nil {
		log.Fatal(err)
	}
	client, err := websip.NewClient(ua)
	if err != nil {
		log.Fatal(err)
	}

	if _, err := client.Register(ctx, websip.WithBearerToken(*token)); err != nil {
		log.Fatal(err)
	}

	dialog, response, err := client.Invite(ctx,
		sip.Uri{Scheme: "sip", User: "demo", Host: *host},
		[]byte("v=0\r\no=websip 1 1 IN IP4 127.0.0.1\r\ns=WebSIP demo\r\n"),
		websip.WithBearerToken(*token),
	)
	if err != nil {
		log.Fatal(err)
	}
	fmt.Printf("INVITE response: %d %s, dialog=%s\n", response.StatusCode, response.Reason, dialog.ID())
	<-ctx.Done()
	log.Printf("interrupt received, ending dialog")
	byeCtx, cancelBye := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancelBye()
	if _, err := dialog.Bye(byeCtx); err != nil {
		log.Printf("BYE failed: %v", err)
	}
}
