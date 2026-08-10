package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"os"
	"os/signal"
	"syscall"

	"github.com/emiago/sipgo/sip"
	"websip"
)

func main() {
	host := flag.String("host", "localhost:8080", "WebSIP server host and port")
	token := flag.String("token", "demo-token", "demo bearer token")
	flag.Parse()

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	ua, err := websip.NewUA(websip.NewWebSocketTransport(),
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
		sip.Uri{Scheme: "sip", User: "demo", Host: "example.com"},
		websip.WithBearerToken(*token),
		websip.WithBody("application/sdp", []byte("v=0\r\no=websip 1 1 IN IP4 127.0.0.1\r\ns=WebSIP demo\r\n")))
	if err != nil {
		log.Fatal(err)
	}
	fmt.Printf("INVITE response: %d %s, dialog=%s\n", response.StatusCode, response.Reason, dialog.ID())
	<-ctx.Done()
	_, _ = dialog.Bye(context.Background())
}
