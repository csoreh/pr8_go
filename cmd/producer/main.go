package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"log"
	"os"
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

func main() {
	file := flag.String("file", "sample.mp4", "назва вхідного відеофайлу")
	res := flag.String("res", "1280x720", "цільова роздільна здатність")
	count := flag.Int("n", 1, "скільки завдань опублікувати")
	flag.Parse()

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

	q, err := ch.QueueDeclare(model.QueueName, true, false, false, false, nil)
	if err != nil {
		log.Fatalf("оголошення черги: %v", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	for i := 1; i <= *count; i++ {
		name := *file
		if *count > 1 {
			name = fmt.Sprintf("%d_%s", i, *file)
		}
		task := model.NewVideoTask(name, *res)

		body, err := json.Marshal(task)
		if err != nil {
			log.Fatalf("json: %v", err)
		}

		err = ch.PublishWithContext(ctx, "", q.Name, false, false, amqp.Publishing{
			ContentType:  "application/json",
			DeliveryMode: amqp.Persistent,
			MessageId:    task.ID.String(),
			Timestamp:    task.CreatedAt,
			Body:         body,
		})
		if err != nil {
			log.Fatalf("публікація %d: %v", i, err)
		}
		log.Printf("[%d/%d] у черзі: %s (%s, %s)", i, *count, task.ID, task.Filename, task.Resolution)
	}
	log.Printf("готово, опубліковано %d завдань у '%s'", *count, q.Name)
}
