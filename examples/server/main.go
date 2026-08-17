package main

import (
	"flag"
	"log"
	"net/http"
	"time"

	"github.com/emiago/websip"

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
		log.Printf("REGISTER received")
		if !bearerAuthorized(tx.Request, *token) {
			res := sip.NewResponseFromRequest(tx.Request, 401, "Unauthorized", nil)
			res.AppendHeader(sip.NewHeader("WWW-Authenticate", `Bearer realm="example"`))
			_ = tx.Respond(res)
			return
		}

		_ = tx.RespondStatus(200, "OK")
	})
	server.OnDialog(func(dialog *websip.Dialog) {
		log.Printf("new dialog received: id=%s", dialog.ID())
		if !bearerAuthorized(dialog.InitialRequest(), *token) {
			_ = dialog.Respond(401, "Unauthorized", nil,
				sip.NewHeader("WWW-Authenticate", `Bearer realm="example"`))
			return
		}
		response := []byte("v=0\r\no=websip 1 1 IN IP4 127.0.0.1\r\ns=WebSIP demo\r\n")
		if err := dialog.Answer(response); err != nil {
			log.Printf("failed to answer dialog: %v", err)
			return
		}
		// OnDialog owns the dialog for the duration of this blocking
		// callback. A remote BYE cancels Context and releases the handler.
		<-dialog.Context().Done()
	})
	server.OnBye(func(tx *websip.Transaction) {
		log.Printf("BYE received")
		if err := tx.Respond(200, "OK", nil); err != nil {
			log.Printf("failed to respond to BYE: %v", err)
		}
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
