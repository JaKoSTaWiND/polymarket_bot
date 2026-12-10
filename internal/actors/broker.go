package actors

import "sync"

type Subject string // Адрес

type Broker struct {
	Mutex       sync.RWMutex
	Subjects    []Subject
	Subscribers map[Subject]map[AID]struct{} // Подписки в формате 1:M : Subject имеет set из Акторов
}
