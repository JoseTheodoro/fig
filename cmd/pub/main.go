package main

import (
	"context"
	"fmt"
	"log"
	"math/rand"
	"os"
	"os/signal"
	"syscall"

	"github.com/JoseTheodoro/fig/client"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	clientIDRand := fmt.Sprintf("CLIENT-%d", rand.Int31n(20))
	cli := client.New(client.WithClientID(clientIDRand))

	if err := cli.Connect(ctx); err != nil {
		log.Fatal("connect", err)
	}

	log.Printf("client %s connected", clientIDRand)

	jsonPayload := []byte(`{"order_id":"ORD-9955"}`)

	if err := cli.Publish(ctx, "orders/approved", jsonPayload); err != nil {
		log.Fatal(err)
	}

}
