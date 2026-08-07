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
	url := flag.String("url", "ws://localhost:8080/websip", "WebSIP WebSocket endpoint")
	token := flag.String("token", "demo-token", "demo bearer token")
	flag.Parse()

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	conn, _, err := websip.DialWebSocket(ctx, *url, nil)
	if err != nil {
		log.Fatal(err)
	}
	client := websip.NewClient(conn)

	register := sip.NewRequest(sip.REGISTER, sip.Uri{Scheme: "sip", Host: "example.com"})
	register.AppendHeader(sip.NewHeader("From", "<sip:alice@example.com>"))
	register.AppendHeader(sip.NewHeader("To", "<sip:alice@example.com>"))
	register.AppendHeader(sip.NewHeader("Authorization", "Bearer "+*token))
	if _, err := client.Register(ctx, register); err != nil {
		log.Fatal(err)
	}

	invite := sip.NewRequest(sip.INVITE, sip.Uri{Scheme: "sip", User: "demo", Host: "example.com"})
	invite.AppendHeader(sip.NewHeader("From", "<sip:alice@example.com>"))
	invite.AppendHeader(sip.NewHeader("To", "<sip:demo@example.com>"))
	invite.AppendHeader(sip.NewHeader("Content-Type", "application/sdp"))
	invite.SetBody([]byte("v=0\r\no=websip 1 1 IN IP4 127.0.0.1\r\ns=WebSIP demo\r\n"))

	dialog, response, err := client.Invite(ctx, invite)
	if err != nil {
		log.Fatal(err)
	}
	fmt.Printf("INVITE response: %d %s, dialog=%s\n", response.StatusCode, response.Reason, dialog.ID())
	<-ctx.Done()
	_, _ = dialog.Bye(context.Background(), invite.Recipient)
}
