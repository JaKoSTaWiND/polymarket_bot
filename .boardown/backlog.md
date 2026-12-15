## actor system

---
id: PB-1
type: feature
status: todo
order: 100
createdAt: "2026-12-15T20:24:11.532Z"
updatedAt: "2026-12-15T20:24:49.100Z"
---

Что добавить в первую очередь\n\n1. Stop — остановить актора по AID, дождаться завершения и освободить его ID. В Hollywood есть Stop для быстрой остановки и Poison для остановки после обработки очереди. Hollywood Engine\n2. Shutdown — остановить все акторы при завершении твоего Go-приложения.\n3. Request и Respond — отправить запрос и получить ответ с таймаутом. Например, запросить снимок состояния рынка. Hollywood Request · Hollywood Respond\n\n### Что ещё умеет Hollywood внутри одного процесса\n\n- Forward — переслать текущее сообщение другому актору. Hollywood Context\n- SendRepeat — отправлять сообщение периодически. Hollywood SendRepeat\n- Subscribe, Unsubscribe, BroadcastEvent — подписка, отписка и рассылка событий. Для твоего Broker этому соответствуют Subscribe, Unsubscribe и Publish по Subject. Hollywood Eventstream · Твой Broker\n- SpawnChild, Parent, Child, Children — создание дочерних акторов и навигация по их иерархии. Hollywood Context\n- SpawnFunc — запустить функцию как актор без собственного состояния. Hollywood SpawnFunc\n- WithMaxRestarts, WithRestartDelay — настроить автоматический перезапуск после сбоя. Hollywood Actor Options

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
