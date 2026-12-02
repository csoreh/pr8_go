package model

import (
	"time"

	"github.com/google/uuid"
)

const QueueName = "video_tasks"

type VideoTask struct {
	ID         uuid.UUID `json:"id"`
	Filename   string    `json:"filename"`
	Resolution string    `json:"resolution"`
	CreatedAt  time.Time `json:"created_at"`
}

func NewVideoTask(file, res string) VideoTask {
	return VideoTask{
		ID:         uuid.New(),
		Filename:   file,
		Resolution: res,
		CreatedAt:  time.Now().UTC(),
	}
}
