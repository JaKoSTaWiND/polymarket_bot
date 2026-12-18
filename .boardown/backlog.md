## заполнить структуры в sdk/api/websocket

---
id: PB-2
type: feature
status: todo
order: 200
createdAt: "2026-12-15T20:25:55.860Z"
updatedAt: "2026-12-15T20:25:55.860Z"
---

## TrackMarket

---
id: PB-3
type: feature
status: todo
order: 300
createdAt: "2026-12-15T20:27:21.418Z"
updatedAt: "2026-12-15T20:27:21.418Z"
---

## actor system

---
id: PB-1
type: feature
priority: high
status: todo
order: 100
createdAt: "2026-12-15T20:24:11.532Z"
updatedAt: "2026-12-18T07:26:29.176Z"
---

Что добавить в первую очередь\n\n1. Что ещё умеет Hollywood внутри одного процесса\n\n- Forward — переслать текущее сообщение другому актору. Hollywood Context\n- SendRepeat — отправлять сообщение периодически. Hollywood SendRepeat\n- Subscribe, Unsubscribe, BroadcastEvent — подписка, отписка и рассылка событий. Для твоего Broker этому соответствуют Subscribe, Unsubscribe и Publish по Subject. Hollywood Eventstream · Твой Broker\n- SpawnChild, Parent, Child, Children — создание дочерних акторов и навигация по их иерархии. Hollywood Context\n- SpawnFunc — запустить функцию как актор без собственного состояния. Hollywood SpawnFunc\n- WithMaxRestarts, WithRestartDelay — настроить автоматический перезапуск после сбоя. Hollywood Actor Options

## поиск акторов при реквест и респонд

---
id: PB-4
type: feature
priority: critical
status: todo
order: 400
createdAt: "2026-12-15T21:54:55.074Z"
updatedAt: "2026-12-15T21:54:55.074Z"
---

## actor dependencies

---
id: PB-5
type: feature
status: todo
order: 500
createdAt: "2026-12-18T07:27:23.817Z"
updatedAt: "2026-12-18T07:27:23.817Z"
---

через замыкания можно делать SpawnChild необходимых акторов с нужной конфигурацией

## Вынести ошибки из файлов в erroros.go

---
id: PB-6
type: feature
status: todo
order: 600
createdAt: "2026-12-18T07:48:55.452Z"
updatedAt: "2026-12-18T07:48:55.452Z"
---
