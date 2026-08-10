package main

import (
	"log"
	"net/http"
	"time"

	"github.com/emiago/sipgo/sip"
	"websip"
)

func main() {
	ua, err := websip.NewUA(nil)
	if err != nil {
		log.Fatal(err)
	}
	server, err := websip.NewServer(ua)
	if err != nil {
		log.Fatal(err)
	}
	server.OnRegister(func(tx *websip.RegisterTransaction) {
		if len(tx.Request.GetHeaders("Authorization")) == 0 {
			_ = tx.Respond(401, "Unauthorized", nil,
				sip.NewHeader("WWW-Authenticate", `Bearer realm="example"`))
			return
		}
		_ = tx.Respond(200, "OK", nil)
	})
	server.OnDialog(func(dialog *websip.Dialog) {
		response := []byte("v=0\r\no=websip 1 1 IN IP4 127.0.0.1\r\ns=WebSIP demo\r\n")
		_ = dialog.Answer(response)
	})
	mux := http.NewServeMux()
	mux.Handle("/websip", http.HandlerFunc(server.ServeHTTP))
	httpServer := &http.Server{
		Addr:              ":8080",
		Handler:           mux,
		ReadHeaderTimeout: 5 * time.Second,
	}

	log.Printf("WebSIP server listening on ws://localhost:8080/websip")
	log.Fatal(httpServer.ListenAndServe())
}
