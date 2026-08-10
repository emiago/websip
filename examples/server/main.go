package main

import (
	"flag"
	"log"
	"net/http"
	"time"

	"websip"

	"github.com/emiago/sipgo/sip"
)

func bearerAuthorized(req *sip.Request, expected string) bool {
	if req == nil || expected == "" {
		return false
	}
	want := "Bearer " + expected
	for _, header := range req.GetHeaders("Authorization") {
		if header != nil && header.Value() == want {
			return true
		}
	}
	return false
}

func main() {
	token := flag.String("token", "demo-token", "fake bearer token accepted by this example")
	flag.Parse()

	ua, err := websip.NewUA(nil)
	if err != nil {
		log.Fatal(err)
	}
	server, err := websip.NewServer(ua)
	if err != nil {
		log.Fatal(err)
	}
	server.OnRegister(func(tx *websip.RegisterTransaction) {
		if !bearerAuthorized(tx.Request, *token) {
			_ = tx.Respond(401, "Unauthorized", nil,
				sip.NewHeader("WWW-Authenticate", `Bearer realm="example"`))
			return
		}

		_ = tx.Respond(200, "OK", nil)
	})
	server.OnDialog(func(dialog *websip.Dialog) {
		if !bearerAuthorized(dialog.InitialRequest(), *token) {
			_ = dialog.Respond(401, "Unauthorized", nil,
				sip.NewHeader("WWW-Authenticate", `Bearer realm="example"`))
			return
		}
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
