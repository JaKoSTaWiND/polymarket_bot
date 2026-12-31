---
status: current
name: actor system
startDate: "2026-12-25"
---

## В cell.go:139 при переполненном Mailbox уведомление о таймауте теряется. Воспроизвёл тестом. Это стоит решить отдельно.

---
id: PB-8
type: feature
status: todo
order: 300
createdAt: "2026-12-25T03:36:15.741Z"
updatedAt: "2026-12-25T03:37:07.213Z"
---

## actor system

---
id: PB-1
type: feature
priority: high
status: todo
order: 200
createdAt: "2026-12-15T20:24:11.532Z"
updatedAt: "2026-12-25T03:37:23.592Z"
---

Что добавить в первую очередь\n\n1. Что ещё умеет Hollywood внутри одного процесса\n\n- Forward — переслать текущее сообщение другому актору. Hollywood Context\n- SendRepeat — отправлять сообщение периодически. Hollywood SendRepeat\n- Subscribe, Unsubscribe, BroadcastEvent — подписка, отписка и рассылка событий. Для твоего Broker этому соответствуют Subscribe, Unsubscribe и Publish по Subject. Hollywood Eventstream · Твой Broker\n- SpawnChild, Parent, Child, Children — создание дочерних акторов и навигация по их иерархии. Hollywood Context\n- SpawnFunc — запустить функцию как актор без собственного состояния. Hollywood SpawnFunc\n- WithMaxRestarts, WithRestartDelay — настроить автоматический перезапуск после сбоя. Hollywood Actor Options

## actor dependencies

---
id: PB-5
type: feature
status: todo
order: 100
createdAt: "2026-12-18T07:27:23.817Z"
updatedAt: "2026-12-25T03:38:04.681Z"
---

через замыкания можно делать SpawnChild необходимых акторов с нужной конфигурацией

## Вынести ошибки из файлов в erroros.go

---
id: PB-6
type: feature
priority: high
status: done
order: 400
createdAt: "2026-12-18T07:48:55.452Z"
updatedAt: "2026-12-25T03:41:57.842Z"
---

## Рефакторинг Request и RequestByKind в актор систем

---
id: PB-7
type: feature
priority: critical
status: done
order: 350
createdAt: "2026-12-18T11:25:25.686Z"
updatedAt: "2026-12-25T03:42:03.139Z"
---

## поиск акторов при реквест и респонд

---
id: PB-4
type: feature
priority: critical
status: done
order: 375
createdAt: "2026-12-15T21:54:55.074Z"
updatedAt: "2026-12-25T03:42:04.887Z"
---

## child

---
id: PB-13
type: feature
status: done
order: 325
createdAt: "2026-12-25T03:42:18.461Z"
updatedAt: "2026-12-29T14:41:41.517Z"
---

child children parent spawnchild

## broker

---
id: PB-14
type: feature
status: todo
order: 600
createdAt: "2026-12-25T03:42:32.789Z"
updatedAt: "2026-12-25T03:43:51.051Z"
---

subscribe
unsubscribe
publish

## middleware

---
id: PB-15
type: feature
status: todo
order: 800
createdAt: "2026-12-26T17:17:01.808Z"
updatedAt: "2026-12-26T17:17:01.808Z"
---

## переработать конфиги аткоров

---
id: PB-16
type: feature
status: todo
order: 900
createdAt: "2026-12-29T15:19:07.231Z"
updatedAt: "2026-12-29T15:19:07.231Z"
---

у меня должна быть функция CreateConfig которая возвращает struct любой

## вынести request'ы в отдельную структуру Post отвечающую только за транспортировку ActorMessage

---
id: PB-17
type: feature
status: todo
order: 1000
createdAt: "2026-12-30T19:53:40.495Z"
updatedAt: "2026-12-30T19:53:40.495Z"
---
