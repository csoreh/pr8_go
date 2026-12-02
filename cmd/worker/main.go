package main

import (
	"encoding/json"
	"log"
	"math/rand/v2"
	"os"
	"os/signal"
	"syscall"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"

	"media-pipeline/model"
)

func brokerURL() string {
	if u := os.Getenv("AMQP_URL"); u != "" {
		return u
	}
	return "amqp://guest:guest@localhost:5672/"
}

func transcode(t model.VideoTask) {
	time.Sleep(time.Duration(1500+rand.IntN(2500)) * time.Millisecond)
}

func main() {
	conn, err := amqp.Dial(brokerURL())
	if err != nil {
		log.Fatalf("RabbitMQ недоступний: %v", err)
	}
	defer conn.Close()

	ch, err := conn.Channel()
	if err != nil {
		log.Fatalf("канал: %v", err)
	}
	defer ch.Close()

	if _, err := ch.QueueDeclare(model.QueueName, true, false, false, false, nil); err != nil {
		log.Fatalf("оголошення черги: %v", err)
	}
	// одне непідтверджене повідомлення на worker — щоб навантаження ділилося чесно
	if err := ch.Qos(1, 0, false); err != nil {
		log.Fatalf("qos: %v", err)
	}

	deliveries, err := ch.Consume(model.QueueName, "", false, false, false, false, nil)
	if err != nil {
		log.Fatalf("consume: %v", err)
	}

	pid := os.Getpid()
	log.Printf("worker %d чекає завдання з '%s' (Ctrl+C для виходу)", pid, model.QueueName)

	stop := make(chan os.Signal, 1)
	signal.Notify(stop, os.Interrupt, syscall.SIGTERM)

	done := 0
	for {
		select {
		case <-stop:
			log.Printf("worker %d зупиняється, оброблено: %d", pid, done)
			return
		case d, ok := <-deliveries:
			if !ok {
				log.Println("канал доставки закрито брокером")
				return
			}

			var task model.VideoTask
			if err := json.Unmarshal(d.Body, &task); err != nil {
				log.Printf("битий JSON, відкидаю: %v", err)
				d.Nack(false, false)
				continue
			}

			log.Printf("-> старт %s: %s @ %s", task.ID, task.Filename, task.Resolution)
			begin := time.Now()
			transcode(task)

			if err := d.Ack(false); err != nil {
				log.Printf("ack: %v", err)
				continue
			}
			done++
			log.Printf("<- готово %s за %v", task.ID, time.Since(begin).Round(time.Millisecond))
		}
	}
}
