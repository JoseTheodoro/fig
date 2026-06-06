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

	if err := cli.Subscribe(ctx, "orders/approved"); err != nil {
		log.Fatal(err)
	}

	for {
		message, err := cli.Receive(ctx)
		if err != nil {
			log.Fatal(err)
		}

		log.Printf("topic=%s payload=%s", message.Topic, message.Payload)
	}

	// <-ctx.Done()

}
