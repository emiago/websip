package main

import (
	"context"
	"log"
	"net/http"

	"github.com/emiago/sipgo/sip"
	"websip"
)

func main() {
	http.HandleFunc("/websip", func(w http.ResponseWriter, r *http.Request) {
		conn, err := websip.AcceptWebSocket(w, r)
		if err != nil {
			log.Printf("accept websocket: %v", err)
			return
		}

		ua, err := websip.NewUA(conn)
		if err != nil {
			log.Printf("create user agent: %v", err)
			return
		}
		server, err := websip.NewServer(ua)
		if err != nil {
			log.Printf("create server: %v", err)
			return
		}
		server.OnRegister(func(req *sip.Request) {
			if len(req.GetHeaders("Authorization")) == 0 {
				_ = server.Respond(req, 401, "Unauthorized", nil,
					sip.NewHeader("WWW-Authenticate", `Bearer realm="example"`))
				return
			}
			_ = server.Respond(req, 200, "OK", nil,
				sip.NewHeader("Supported", "websip.v1,webrtc"),
				sip.NewHeader("Allow", "INVITE,CANCEL,BYE"),
				sip.NewHeader("Expires", "900"))
		})
		server.OnDialog(func(dialog *websip.Dialog) {
			response := []byte("v=0\r\no=websip 1 1 IN IP4 127.0.0.1\r\ns=WebSIP demo\r\n")
			_ = dialog.Respond(200, "OK", response,
				sip.NewHeader("Content-Type", "application/sdp"))
		})
		go func() {
			if err := server.Serve(context.Background()); err != nil {
				log.Printf("websip connection: %v", err)
			}
		}()
	})

	log.Printf("WebSIP server listening on ws://localhost:8080/websip")
	log.Fatal(http.ListenAndServe(":8080", nil))
}
